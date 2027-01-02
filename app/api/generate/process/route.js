
import { neon } from '@neondatabase/serverless';
import { randomInt, randomUUID } from 'node:crypto';

const sql = neon(process.env.DATABASE_URL);

const CHUNK_SIZE = 5000;
const CHARS =
  'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

function generateCode() {
  let code = '';

  for (let i = 0; i < 7; i++) {
    code += CHARS[randomInt(CHARS.length)];
  }

  return code;
}

function generateUniqueCandidates(count) {
  const codes = new Set();

  while (codes.size < count) {
    codes.add(generateCode());
  }

  return [...codes];
}

export async function POST(request) {
  let jobId;
  let token;

  try {
    const body = await request.json();
    jobId = Number(body.jobId);

    if (!Number.isSafeInteger(jobId) || jobId < 1) {
      return Response.json(
        { error: 'Invalid job ID' },
        { status: 400 }
      );
    }

    token = randomUUID();

    const locked = await sql`
      UPDATE generation_jobs
      SET lock_token = ${token},
          locked_until = NOW() + INTERVAL '60 seconds'
      WHERE id = ${jobId}
        AND status IN ('pending', 'running')
        AND (
          locked_until IS NULL
          OR locked_until < NOW()
        )
      RETURNING id, generated_count, status
    `;

    if (!locked.length) {
      const jobs = await sql`
        SELECT id, generated_count, status
        FROM generation_jobs
        WHERE id = ${jobId}
        LIMIT 1
      `;

      const job = jobs[0];

      if (!job) {
        return Response.json(
          { error: 'Generation job not found' },
          { status: 404 }
        );
      }

      if (job.status === 'paused' || job.status === 'pausing') {
        return Response.json(
          { error: 'Generation job is pausing or paused' },
          { status: 409 }
        );
      }

      return Response.json(
        { error: 'This job is already being processed' },
        { status: 409 }
      );
    }

    const job = locked[0];

    // Generate unique candidates inside this batch.
    const candidates = generateUniqueCandidates(CHUNK_SIZE);

    // PostgreSQL remains the final authority on uniqueness.
    // Existing codes are rejected by the global unique constraint.
    const updated = await sql`
      WITH inserted AS (
        INSERT INTO generation_job_codes (job_id, code)
        SELECT ${jobId}, item.code
        FROM jsonb_to_recordset(
          ${JSON.stringify(candidates.map(code => ({ code })))}::jsonb
        ) AS item(code VARCHAR(7))
        WHERE EXISTS (
          SELECT 1
          FROM generation_jobs
          WHERE id = ${jobId}
            AND lock_token = ${token}
            AND status IN ('pending', 'running', 'pausing')
        )
        ON CONFLICT (code) DO NOTHING
        RETURNING code
      )
      UPDATE generation_jobs
      SET generated_count = generated_count +
            (SELECT COUNT(*) FROM inserted),
          status = CASE
            WHEN status = 'pausing' THEN 'pausing'
            ELSE 'running'
          END,
          lock_token = NULL,
          locked_until = NULL
      WHERE id = ${jobId}
        AND lock_token = ${token}
        AND status IN ('pending', 'running', 'pausing')
      RETURNING id, target_count, generated_count, status
    `;

    if (!updated.length) {
      return Response.json(
        {
          error: 'Job changed while processing. Please refresh and check its status.'
        },
        { status: 409 }
      );
    }

    const inserted = (
      Number(updated[0].generated_count) -
      Number(job.generated_count)
    );

    return Response.json({
      success: true,
      batchSize: CHUNK_SIZE,
      inserted,
      duplicatesSkipped: CHUNK_SIZE - inserted,
      job: updated[0]
    });

  } catch (error) {
    console.error('Generation processing error:', error);

    if (jobId && token) {
      try {
        await sql`
          UPDATE generation_jobs
          SET lock_token = NULL,
              locked_until = NULL
          WHERE id = ${jobId}
            AND lock_token = ${token}
        `;
      } catch (releaseError) {
        console.error('Lock release error:', releaseError);
      }
    }

    return Response.json(
      { error: 'Unable to process generation batch' },
      { status: 500 }
    );
  }
}

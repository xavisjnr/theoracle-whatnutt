
import { neon } from '@neondatabase/serverless';

const sql = neon(process.env.DATABASE_URL);

const BATCH_SIZE = 500;
const CONCURRENCY = 500;

const headers = {
  'Cache-Control': 'no-store'
};

// Only performs the HTTP check.
// Database writes are handled separately in batches.
async function checkCode(item) {
  try {
    const response = await fetch(
      `https://b2h.to/${item.code}`,
      {
        method: 'GET',
        redirect: 'manual',
        signal: AbortSignal.timeout(12000),
        headers: {
          'User-Agent': 'Mozilla/5.0'
        }
      }
    );

    const location = response.headers.get('location');
    let destination = null;

    if (location) {
      const url = new URL(location, 'https://b2h.to');

      if (
        ['www.28aff.com', '28aff.com'].includes(url.hostname)
      ) {
        destination = url.href;
      }
    }

    return {
      id: item.id,
      code: item.code,
      source: item.source,
      result: destination ? 'match' : 'no_match',
      destination,
      error: null
    };

  } catch (error) {
    return {
      id: item.id,
      code: item.code,
      source: item.source,
      result: 'error',
      destination: null,
      error: String(
        error.message || 'Check failed'
      ).slice(0, 500)
    };
  }
}

async function runChecks(items) {
  const results = new Array(items.length);
  let nextIndex = 0;

  async function worker() {
    while (true) {
      const index = nextIndex++;

      if (index >= items.length) return;

      results[index] = await checkCode(items[index]);
    }
  }

  await Promise.all(
    Array.from(
      {
        length: Math.min(CONCURRENCY, items.length)
      },
      () => worker()
    )
  );

  return results;
}

// Save all results through one database statement.
async function saveResults(results) {
  if (!results.length) return;

  const payload = JSON.stringify(results);

  await sql`
    WITH input AS (
      SELECT *
      FROM jsonb_to_recordset(${payload}::jsonb)
      AS item(
        id BIGINT,
        code VARCHAR(7),
        source VARCHAR,
        result VARCHAR,
        destination TEXT,
        error TEXT
      )
    ),

    saved_matches AS (
      INSERT INTO matches (code, destination)
      SELECT code, destination
      FROM input
      WHERE result = 'match'
      ON CONFLICT (code) DO NOTHING
      RETURNING code
    ),

    updated_queue AS (
      UPDATE code_queue AS q
      SET
        status = CASE
          WHEN item.result = 'error' THEN 'failed'
          ELSE 'processed'
        END,
        processed_at = NOW(),
        checked_at = NOW(),
        processing_started_at = NULL,
        last_result = item.result,
        last_error = item.error
      FROM input AS item
      WHERE q.id = item.id
        AND q.status = 'processing'
      RETURNING q.id
    ),

    saved_logs AS (
      INSERT INTO activity_logs (
        event_type,
        code,
        details
      )
      SELECT
        CASE
          WHEN result = 'match' THEN 'match'
          ELSE 'failed'
        END,
        code,
        CASE
          WHEN result = 'match'
            THEN 'Redirect matched 28aff.com. Source: ' || source
          ELSE error
        END
      FROM input
      WHERE result IN ('match', 'error')
      RETURNING id
    )

    SELECT
      (SELECT COUNT(*) FROM updated_queue)::INTEGER
        AS updated_count,
      (SELECT COUNT(*) FROM saved_matches)::INTEGER
        AS matches_saved,
      (SELECT COUNT(*) FROM saved_logs)::INTEGER
        AS logs_saved
  `;
}

export async function POST(request) {
  try {
    let jobId = null;

    try {
      const body = await request.json();

      if (body.jobId !== undefined && body.jobId !== null) {
        jobId = Number(body.jobId);

        if (!Number.isSafeInteger(jobId) || jobId < 1) {
          return Response.json(
            { error: 'Invalid generation job ID.' },
            { status: 400, headers }
          );
        }
      }
    } catch {
      // Empty request body is allowed for manual queue checking.
    }

    // Claim pending codes and recover stale processing codes.
    const claimed = await sql`
      WITH candidates AS (
        SELECT q.id
        FROM code_queue q
        WHERE (
          q.status = 'pending'
          OR (
            q.status = 'processing'
            AND q.processing_started_at <
                NOW() - INTERVAL '5 minutes'
          )
        )
        AND (
          ${jobId}::BIGINT IS NULL
          OR q.generation_job_id = ${jobId}
        )
        AND (
          ${jobId}::BIGINT IS NULL
          OR q.source <> 'generated'
          OR q.generation_job_id IS NULL
          OR EXISTS (
            SELECT 1
            FROM generation_jobs j
            WHERE j.id = q.generation_job_id
              AND j.status IN ('running', 'pausing')
          )
        )
        ORDER BY q.created_at ASC
        LIMIT ${BATCH_SIZE}
        FOR UPDATE OF q SKIP LOCKED
      )
      UPDATE code_queue AS q
      SET
        status = 'processing',
        processing_started_at = NOW(),
        last_error = NULL
      FROM candidates
      WHERE q.id = candidates.id
      RETURNING q.id, q.code, q.source
    `;

    // Perform HTTP checks without individual database writes.
    const results = await runChecks(claimed);

    // If this database operation fails, leave claimed rows
    // processing so they can be recovered after the timeout.
    await saveResults(results);

    // Check the remaining workload.
    const remaining = await sql`
      SELECT
        COUNT(*) FILTER (
          WHERE status = 'pending'
        )::INTEGER AS pending,

        COUNT(*) FILTER (
          WHERE status = 'processing'
        )::INTEGER AS processing

      FROM code_queue
      WHERE (
        ${jobId}::BIGINT IS NULL
        OR generation_job_id = ${jobId}
      )
      AND (
        ${jobId}::BIGINT IS NULL
        OR source <> 'generated'
        OR generation_job_id IS NULL
        OR EXISTS (
          SELECT 1
          FROM generation_jobs j
          WHERE j.id = code_queue.generation_job_id
            AND j.status IN ('running', 'pausing')
        )
      )
    `;

    const pendingCount = Number(remaining[0].pending || 0);
    const processingCount = Number(remaining[0].processing || 0);

    const finished =
      pendingCount === 0 && processingCount === 0;

    return Response.json({
      success: true,
      finished,
      batchSize: claimed.length,
      pendingCount,
      processingCount,
      checked: results.filter(
        item => item.result !== 'error'
      ).length,
      matches: results.filter(
        item => item.result === 'match'
      ).length,
      failed: results.filter(
        item => item.result === 'error'
      ).length,
      results: results.map(item => ({
        code: item.code,
        source: item.source,
        result: item.result,
        destination: item.destination,
        error: item.error,
        success: item.result !== 'error'
      }))
    }, { headers });

  } catch (error) {
    console.error('Queue batch processing error:', error);

    return Response.json(
      {
        success: false,
        error: 'Unable to process the next batch'
      },
      { status: 500, headers }
    );
  }
}

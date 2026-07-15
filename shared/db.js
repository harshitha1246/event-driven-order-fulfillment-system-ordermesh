const { Pool } = require('pg');

function createPool(connectionString) {
  return new Pool({ connectionString });
}

async function ensureQuery(pool, sql) {
  await pool.query(sql);
}

async function withTransaction(pool, work) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackError) {
      error.rollbackError = rollbackError;
    }
    throw error;
  } finally {
    client.release();
  }
}

module.exports = {
  createPool,
  ensureQuery,
  withTransaction,
};

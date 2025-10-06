/**
 * Cleanup / Cron Service (Node.js)
 * * This service runs on a schedule (e.g., every hour) to perform database maintenance:
 * 1. Identifies and deletes expired URL mappings from PostgreSQL.
 * 2. Removes the corresponding expired keys from the Redis cache.
 */
const { Pool } = require('pg');
const Redis = require('ioredis');

// --- Configuration ---
const CLEANUP_INTERVAL_MS = 3600000; // Run every 1 hour (60 minutes * 60 seconds * 1000 ms)
const REDIS_KEY_PREFIX = 'url:'; // Must match the prefix used by the URL Creator Service

// --- Database & Cache Setup ---

const pgPool = new Pool({
    user: process.env.POSTGRES_USER || 'postgres',
    host: 'postgres', // Docker Compose service name
    database: process.env.POSTGRES_DB || 'urlshortener',
    password: process.env.POSTGRES_PASSWORD || 'postgres',
    port: 5432,
    connectionTimeoutMillis: 5000, 
    idleTimeoutMillis: 30000,
});

const redisClient = new Redis({
    host: 'redis', // Docker Compose service name
    port: 6379,
});

redisClient.on('error', (err) => {
    console.error('[REDIS] Connection error:', err.message);
});

const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

// --- Core Cleanup Logic ---

/**
 * Executes the cleanup process: deletes expired records from DB and Cache.
 */
async function runCleanup() {
    console.log(`\n[CLEANUP] Starting cleanup job at ${new Date().toISOString()}`);

    let client;
    try {
        // 1. Acquire a DB client
        client = await pgPool.connect();

        // 2. Select keys that have expired before the current timestamp (NOW())
        // We select the keys *before* deleting, so we know what to delete from Redis.
        const selectQuery = `
            SELECT short_key FROM url_mappings 
            WHERE expires_at < NOW();
        `;
        const expiredKeysResult = await client.query(selectQuery);
        const expiredKeys = expiredKeysResult.rows.map(row => row.short_key);

        if (expiredKeys.length === 0) {
            console.log('[CLEANUP] No expired URLs found in the database. Exiting job.');
            return;
        }

        console.log(`[PG] Found ${expiredKeys.length} expired URLs to delete.`);

        // 3. Delete the expired records from PostgreSQL
        const deleteQuery = `
            DELETE FROM url_mappings 
            WHERE short_key = ANY($1::varchar[]);
        `;
        const deleteResult = await client.query(deleteQuery, [expiredKeys]);
        
        console.log(`[PG] Successfully deleted ${deleteResult.rowCount} records from url_mappings.`);

        // 4. Cleanup Redis Cache (Bulk Deletion)
        const redisKeys = expiredKeys.map(key => `${REDIS_KEY_PREFIX}${key}`);
        
        // Use the Redis DEL command for bulk deletion
        const redisDeleteCount = await redisClient.del(...redisKeys);
        
        console.log(`[REDIS] Successfully deleted ${redisDeleteCount} keys from Redis cache.`);

    } catch (error) {
        console.error('[CLEANUP ERROR] Fatal error during cleanup process:', error.message, error.stack);
    } finally {
        if (client) {
            client.release();
        }
        console.log('[CLEANUP] Cleanup job finished.');
    }
}

// --- Initialization and Scheduling ---

/**
 * Attempts to connect to PostgreSQL with retries before starting the schedule.
 */
async function attemptPgConnectWithRetry(retries = 10, delay = 2000) {
    for (let i = 0; i < retries; i++) {
        try {
            console.log(`[PG INIT] Attempting connection to PostgreSQL... (Attempts left: ${retries - i})`);
            const client = await pgPool.connect();
            client.release(); 
            console.log("[PG] Successfully connected to PostgreSQL.");
            return true;
        } catch (err) {
            if (i < retries - 1) {
                console.warn(`[PG INIT] Connection refused. Retrying in ${delay / 1000}s...`);
                await sleep(delay);
            } else {
                console.error("[PG] Initial database connection failed: Exceeded retry limit.", err.stack);
                return false;
            }
        }
    }
    return false;
}

// Start the service
async function startCleanupService() {
    console.log('[SERVICE] Starting Cleanup Service...');
    
    // 1. Wait for Redis connection
    await new Promise(resolve => redisClient.on('connect', resolve));
    console.log('[REDIS] Successfully connected to Redis.');
    
    // 2. Wait for PG connection
    const pgSuccess = await attemptPgConnectWithRetry();

    if (pgSuccess) {
        // Run once immediately, then set interval
        await runCleanup(); 
        
        console.log(`[SCHEDULER] Cleanup service scheduled to run every ${CLEANUP_INTERVAL_MS / 1000 / 60} minutes.`);
        setInterval(runCleanup, CLEANUP_INTERVAL_MS);
    } else {
        console.error('[FATAL] Cannot start Cleanup Service: PostgreSQL connection failed. Exiting.');
    }
}

startCleanupService();

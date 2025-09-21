const Queue = require('bull');

const notificationQueue = new Queue('notifications', {
    redis: {
        host: process.env.REDIS_HOST || '127.0.0.1',
        port: process.env.REDIS_PORT || 6379,
    }
});

// Log when a job is added to the queue
notificationQueue.on('added', (job) => {
    console.log(`Job added: ${job.id} - ${job.name} | Data:`, job.data);
});

// Log when a job starts processing
notificationQueue.on('active', (job) => {
    console.log(`Job started: ${job.id}`);
});

// Log when a job is completed
notificationQueue.on('completed', (job, result) => {
    console.log(`Job completed: ${job.id} - Result:`, result);
});

// Log when a job fails
notificationQueue.on('failed', (job, err) => {
    console.error(`Job failed: ${job.id} - Error:`, err);
});

// Log when a job is removed
notificationQueue.on('removed', (job) => {
    console.log(`Job removed: ${job.id}`);
});

// Log when a job is delayed
notificationQueue.on('delayed', (job) => {
    console.log(`Job delayed: ${job.id}`);
});




module.exports = notificationQueue;
require('dotenv').config();
const express = require('express');
const app = express();
const port = process.env.PORT || 8000;

const notificationQueue = require('./queues/notificationQueue');
// const { orders } = require('./data/orders');

const orders = [];

app.use(express.json());


// create order
app.post('/create-order', async (req, res) => {
    try {
        const { productName, buyerName, sellerName, price, orderStatus = 'pending' } = req.body;
        const order = {
            id: Math.ceil(Math.random() * 10),
            productName,
            buyerName,
            sellerName,
            price,
            orderStatus,
            date: new Date()
        };
        orders.push(order);

        await scheduleNotificationsFor(order);

        return res.status(201).json({ msg: 'Order created', order });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Something went wrong' });
    }
});

// seller route: action = 'post' | 'deliver'
app.post('/order/:id/seller', async (req, res) => {
    try {
        const id = Number(req.params.id);
        const { action } = req.body; // 'post' or 'deliver'
        const order = orders.find(o => o.id === id);
        if (!order) return res.status(404).json({ error: 'Order not found' });

        if (action === 'post') {
            if (order.orderStatus === 'pending') {
                order.orderStatus = 'posted';
                await scheduleNotificationsFor(order);
                // optional immediate notification:
                console.log(`Seller posted order ${id}`);
                return res.json({ msg: 'Order marked posted', order });
            } else {
                return res.status(400).json({ error: `Cannot post order when status=${order.orderStatus}` });
            }
        } else if (action === 'delivered') {
            // allow posting -> delivered or pending -> delivered (if seller marks delivered directly)
            order.orderStatus = 'delivered';
            await scheduleNotificationsFor(order);
            console.log(`Seller marked delivered ${id}`);
            return res.json({ msg: 'Order marked delivered', order });
        } else {
            return res.status(400).json({ error: 'Unknown action' });
        }
    } catch (err) {
        console.error(err);
        res.status(500).json({ error: 'Something went wrong' });
    }
});

// buyer confirm route
app.post('/order/:id/buyer/confirm', async (req, res) => {
    try {
        const id = Number(req.params.id);
        const order = orders.find(o => o.id === id);
        if (!order) return res.status(404).json({ error: 'Order not found' });

        order.orderStatus = 'confirmed';
        await scheduleNotificationsFor(order); // will remove outstanding jobs
        console.log(`Buyer confirmed order ${id}`);
        return res.json({ msg: 'Order confirmed by buyer', order });
    } catch (err) {
        console.error(err);
        res.status(500).json({ error: 'Something went wrong' });
    }
});

app.get('/get-orders', (req, res) => res.json({ orders }));

app.get('/queue-status', async (req, res) => {
    try {
        const jobCounts = await notificationQueue.getJobCounts();
        const activeJobs = await notificationQueue.getActive();
        const completedJobs = await notificationQueue.getCompleted();
        const failedJobs = await notificationQueue.getFailed();
        const delayedJobs = await notificationQueue.getDelayed();
        const waitingJobs = await notificationQueue.getWaiting();

        res.json({
            jobCounts,
            activeCount: activeJobs.length,
            completedCount: completedJobs.length,
            failedCount: failedJobs.length,
            delayedCount: delayedJobs.length,
            waitingCount: waitingJobs.length
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});


// helper: remove jobs by orderId + types
async function removeJobs(orderId, types = []) {
    console.log("In remove jobs")
    for (const t of types) {
        // console.log("type", t)
        const jobId = `${orderId}-${t}`;
        const job = await notificationQueue.getJob(jobId);
        if (job) {
            await job.remove();
            console.log(`Removed job ${jobId}`);
        }
    }
}

// helper: (re)schedule a notification job
async function scheduleJob(orderId, type, minutesFromNow, payload = {}) {
    const jobId = `${orderId}-${type}`;
    // remove old job (avoid duplicates)
    console.log("jobId", jobId)
    const existing = await notificationQueue.getJob(jobId);
    if (existing) await existing.remove();

    return notificationQueue.add({ orderId, type, ...payload }, {
        delay: Math.max(0, minutesFromNow * 60 * 1000),
        jobId
    });
}

// schedule notifications depending on order status (called when order created or status changes)
async function scheduleNotificationsFor(order) {
    const id = order.id;
    if (order.orderStatus === 'pending') {
        // clear any previously scheduled posted/delivered jobs first then schedule pending
        await removeJobs(id, ['posted-1', 'posted-2', 'posted-final', 'delivered-1', 'delivered-2', 'delivered-final']);
        await scheduleJob(id, 'pending-1', 2);
        await scheduleJob(id, 'pending-2', 3);
        await scheduleJob(id, 'pending-final', 4);
    } else if (order.orderStatus === 'posted') {
        await removeJobs(id, ['pending-1', 'pending-2', 'pending-final', 'delivered-1', 'delivered-2', 'delivered-final']);
        await scheduleJob(id, 'posted-1', 1);
        await scheduleJob(id, 'posted-2', 2);
        await scheduleJob(id, 'posted-final', 3);
    } else if (order.orderStatus === 'delivered') {
        await removeJobs(id, ['pending-1', 'pending-2', 'pending-final', 'posted-1', 'posted-2', 'posted-final']);
        await scheduleJob(id, 'delivered-1', 1);
        await scheduleJob(id, 'delivered-2', 2);
        await scheduleJob(id, 'delivered-final', 3);
    } else {
        // for cancelled/confirmed etc, remove everything
        await removeJobs(id, ['pending-1', 'pending-2', 'pending-final', 'posted-1', 'posted-2', 'posted-final', 'delivered-1', 'delivered-2', 'delivered-final']);
    }
}

notificationQueue.process(async (job) => {
    console.log("*********NOW PROCESSING**********", job.data)
    const { orderId, type } = job.data;
    const order = orders.find(o => o.id === orderId);

    if (!order) {
        console.log(`[job ${job.id}] Order ${orderId} not found — skipping ${type}`);
        return;
    }

    // ensure job still relevant for current status
    if (type.startsWith('pending') && order.orderStatus !== 'pending') {
        console.log(`[job ${job.id}] skipping ${type} because status=${order.orderStatus}`);
        return;
    }
    if (type.startsWith('posted') && order.orderStatus !== 'posted') {
        console.log(`[job ${job.id}] skipping ${type} because status=${order.orderStatus}`);
        return;
    }
    if (type.startsWith('delivered') && order.orderStatus !== 'delivered') {
        console.log(`[job ${job.id}] skipping ${type} because status=${order.orderStatus}`);
        return;
    }

    // Actual notification actions (replace console.log with real notifier)
    switch (type) {
        case 'pending-1':
            console.log(`(pending-1) Hey ${order.sellerName} first warning to post the order`);
            console.log(`(pending-1) Hey ${order.buyerName} sent first warning to seller`);
            break;
        case 'pending-2':
            console.log(`(pending-2) Hey ${order.sellerName} second warning to post`);
            console.log(`(pending-2) Hey ${order.buyerName} sent second warning to seller`);
            break;
        case 'pending-final':
            console.log(`(pending-final) Hey ${order.sellerName} order cancelled`);
            console.log(`(pending-final) Hey ${order.buyerName} order cancelled - refund soon`);
            order.orderStatus = 'cancelled'; // optionally update status
            break;

        case 'posted-1':
            console.log(`(posted-1) Hey ${order.buyerName} your order is posted and will get delivered soon`);
            break;
        case 'posted-2':
            console.log(`(posted-2) Hey ${order.buyerName} sorry for delay — posted`);
            break;
        case 'posted-final':
            console.log(`(posted-final) Hey ${order.buyerName} escalated — posted`);
            break;

        case 'delivered-1':
            console.log(`(delivered-1) Hey ${order.buyerName} your order is delivered, please confirm`);
            break;
        case 'delivered-2':
            console.log(`(delivered-2) Hey ${order.buyerName} delivered — last warning to confirm`);
            break;
        case 'delivered-final':
            console.log(`(delivered-final) Hey ${order.buyerName} marking as confirmed due to no response`);
            order.orderStatus = 'confirmed';
            break;

        default:
            console.log(`Unknown job type ${type}`);
    }
});




app.listen(port, () => console.log(`Listening on ${port}`));

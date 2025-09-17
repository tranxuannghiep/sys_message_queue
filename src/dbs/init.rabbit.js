'use strict';

const amqp = require('amqplib');

const connectToRabbitMQ = async () => {
    try {
        const connection = await amqp.connect('amqp://localhost');
        if(!connection) {
            throw new Error('Failed to connect to RabbitMQ');
        }

        const channel = await connection.createChannel();

        return { channel, connection };

    } catch (error) {
        console.error('Error connecting to RabbitMQ:', error);
    }
}

const connectToRabbitMQForTest = async () => {
    try {
        const { channel, connection } = await connectToRabbitMQ();

        const queueName = 'test-topic';
        const msg = 'Hello, RabbitMQ!';

        await channel.assertQueue(queueName, { durable: true });

        await channel.sendToQueue(queueName, Buffer.from(msg), { persistent: true });
        console.log(" [x] Sent '%s'", msg);


        await channel.close();
        await connection.close();
    } catch (error) {
        console.error('Error in RabbitMQ test connection:', error);
    }
}

const consumerToQueue = async (channel, queueName) => {
    try {
        await channel.assertQueue(queueName, { durable: true });
        console.log(`Waiting for messages in ${queueName}`);

        channel.consume(queueName, (msg) => {
            if (msg !== null) {
                console.log(`Received message: ${queueName}`, msg.content.toString());
                
            }
        },{
            noAck: true // true: auto ack, false: manual ack
        })
    } catch (error) {
        console.error('Error asserting consumer queue:', error);
    }
}

module.exports = { connectToRabbitMQ, connectToRabbitMQForTest, consumerToQueue };
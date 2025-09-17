'use strict';

const { consumerToQueue, connectToRabbitMQ } = require("../dbs/init.rabbit");

const messageService = {
    consumerToQueue: async (queueName) => {
        try {
            const { channel } = await connectToRabbitMQ()
            await consumerToQueue(channel, queueName)
        } catch (error) {
            console.error('Error in consumerToQueue:', error);
        }
    },

    //case processing
    consumerToQueueNormal: async (queueName) => {
        try {


            const { channel } = await connectToRabbitMQ()

            const notificationQueue = 'notificationQueueProcess'; // assert queue

            // 1.TTL

            // setTimeout(()=>{
            //     channel.consume(notificationQueue, async (msg) => {
            //         if (msg !== null) {
            //             const messageContent = msg.content.toString();
            //             console.log(`Processing message from ${notificationQueue}:`, messageContent);
            //         }
            //     }, {
            //         noAck: true // true: auto ack, false: manual ack
            //     });

            // },15000)

            // 2.LOGIC


            console.log("Processing succeeded for message from", notificationQueue);
            channel.consume(notificationQueue, async (msg) => {
                try {
                    const numberTest = Math.random()
                    console.log("numberTest:", numberTest);

                    if (numberTest < 0.5) {
                        throw new Error("Simulated processing error");
                    }

                    channel.ack(msg);
                } catch (error) {
                    channel.nack(msg, false, false);
                    /**
                     * nack: negative acknowledgment - xác nhận tiêu cực
                     * false: có sắp xếp lại hay không ( true: đẩy ngược lại vào hàng đợi cũ, false: không sắp xếp lại, đẩy vào queue bị lỗi)
                     * false: có nhiều tin nhắn hay không (true: nhiều tin nhắn, false: chỉ một tin nhắn)
                     */
                }

            })


        } catch (error) {
            console.log(error);

        }
    },

    consumerToQueueFailed: async (queueName) => {
        try {
            const { channel } = await connectToRabbitMQ()
            const notificationExchangeDLX = "notificationExchangeDLX";
            const notificationRoutingKeyDLX = "notificationRoutingKeyDLX"; // assert

            const notificationQueueHotFix = 'notificationQueueHotFix'; // assert queue

            await channel.assertExchange(notificationExchangeDLX, 'direct', { durable: true });

            const queueResult = await channel.assertQueue(notificationQueueHotFix, { durable: true, exclusive: false });

            await channel.bindQueue(queueResult.queue, notificationExchangeDLX, notificationRoutingKeyDLX);

            await channel.consume(notificationQueueHotFix, async (msg) => {
                if (msg !== null) {
                    const messageContent = msg.content.toString();
                    console.log(`Processing message from ${notificationQueueHotFix}:`, messageContent);
                }
            }, {
                noAck: true // true: auto ack, false: manual ack
            });


        } catch (error) {
            console.log(error);
        }
    }
}

module.exports = messageService;
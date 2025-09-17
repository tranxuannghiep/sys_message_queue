'use strict';

const { consumerToQueue, consumerToQueueNormal, consumerToQueueFailed } = require("./src/services/consumerQueue.service");
const queueName = "test-topic";
// consumerToQueue(queueName).then(()=>{
//     console.log("Consumer service started for queue:", queueName);
    
// }).catch((e)=>console.log(e));

consumerToQueueNormal(queueName).then(()=>{
    console.log("Consumer service started for queue:", queueName);
    
}).catch((e)=>console.log(e));

consumerToQueueFailed(queueName).then(()=>{
    console.log("Consumer service started for queue:", queueName);
    
}).catch((e)=>console.log(e));
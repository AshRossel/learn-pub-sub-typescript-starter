import { type ChannelModel } from "amqplib";

export enum SimpleQueueType {
  Durable,
  Transient,
}

export async function declareAndBind(
  conn: ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType
) {
  const channel = await conn.createChannel();
  const queue = await channel.assertQueue(queueName, {
    durable: queueType ? false : true,
    autoDelete: queueType ? true : false,
    exclusive: queueType ? true : false,
  });
  await channel.bindQueue(queue.queue, exchange, key);
  return [channel, queue];
}

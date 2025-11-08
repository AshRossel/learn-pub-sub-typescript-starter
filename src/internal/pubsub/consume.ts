import {
  type Channel,
  type ChannelModel,
  type ConsumeMessage,
  type Replies,
} from "amqplib";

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
): Promise<[Channel, Replies.AssertQueue]> {
  const channel = await conn.createChannel();
  const queue = await channel.assertQueue(queueName, {
    durable: queueType ? false : true,
    autoDelete: queueType ? true : false,
    exclusive: queueType ? true : false,
  });
  await channel.bindQueue(queue.queue, exchange, key);
  return [channel, queue];
}

export async function subscribeJSON<T>(
  conn: ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType, // an enum to represent "durable" or "transient"
  handler: (data: T) => void
): Promise<void> {
  const [channel, queue] = await declareAndBind(
    conn,
    exchange,
    queueName,
    key,
    queueType
  );

  channel.consume(queue.queue, (message: ConsumeMessage | null) => {
    if (!message) {
      return;
    }

    let parsedJSON: T;

    try {
      parsedJSON = JSON.parse(message.content.toString("utf8"));
    } catch (error) {
      console.error("Could not see the message:", error);
      return;
    }

    handler(parsedJSON);
    channel.ack(message);
  });
}

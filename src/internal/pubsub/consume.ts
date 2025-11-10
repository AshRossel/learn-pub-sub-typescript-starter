import { decode } from "@msgpack/msgpack";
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

export enum AckType {
  Ack,
  NackRequeue,
  NackDiscard,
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
    arguments: {
      "x-dead-letter-exchange": "peril_dlx",
    },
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
  handler: (data: T) => Promise<AckType> | AckType
): Promise<void> {
  const [channel, queue] = await declareAndBind(
    conn,
    exchange,
    queueName,
    key,
    queueType
  );

  await channel.prefetch(1);
  channel.consume(queue.queue, async (message: ConsumeMessage | null) => {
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

    try {
      const result = await handler(parsedJSON);
      switch (result) {
        case AckType.Ack:
          channel.ack(message);
          console.log("ACK: Processed successfully.");
          break;
        case AckType.NackRequeue:
          channel.nack(message, false, true);
          console.log("NACK Requeue: Message Requeued.");
          break;
        case AckType.NackDiscard:
          channel.nack(message, false, false);
          console.log("NACK Discard: Message Discarded.");
          break;
        default:
          const unreachable: never = result;
          console.error("Unexpected Ack Type:", unreachable);
          break;
      }
    } catch (error) {
      console.error("Error handling message:", error);
      channel.nack(message, false, false);
      return;
    }
  });
}

export async function subscribeMsgPack<T>(
  conn: ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType, // an enum to represent "durable" or "transient"
  handler: (data: T) => Promise<AckType> | AckType
): Promise<void> {
  const [channel, queue] = await declareAndBind(
    conn,
    exchange,
    queueName,
    key,
    queueType
  );

  await channel.prefetch(10);
  channel.consume(queue.queue, async (message: ConsumeMessage | null) => {
    if (!message) {
      return;
    }

    let data: T;

    try {
      data = decode(message.content) as T;
    } catch (error) {
      console.error("Could not see the message:", error);
      return;
    }

    try {
      const result = await handler(data);
      switch (result) {
        case AckType.Ack:
          channel.ack(message);
          console.log("ACK: Processed successfully.");
          break;
        case AckType.NackRequeue:
          channel.nack(message, false, true);
          console.log("NACK Requeue: Message Requeued.");
          break;
        case AckType.NackDiscard:
          channel.nack(message, false, false);
          console.log("NACK Discard: Message Discarded.");
          break;
        default:
          const unreachable: never = result;
          console.error("Unexpected Ack Type:", unreachable);
          break;
      }
    } catch (error) {
      console.error("Error handling message:", error);
      channel.nack(message, false, false);
      return;
    }
  });
}

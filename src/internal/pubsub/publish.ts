import type { ConfirmChannel } from "amqplib";
import { encode } from "@msgpack/msgpack";

export async function publishJSON<T>(
  ch: ConfirmChannel,
  exchange: string,
  routingKey: string,
  value: T
): Promise<void> {
  const valueInJSON = JSON.stringify(value);
  const JSONValueInBytes = Buffer.from(valueInJSON, "utf-8");
  ch.publish(exchange, routingKey, JSONValueInBytes, {
    contentType: "application/json",
  });
}

export async function publishMsgPack<T>(
  ch: ConfirmChannel,
  exchange: string,
  routingKey: string,
  value: T
): Promise<void> {
  const valueInMsgPackEncoded = encode(value);

  try {
    ch.publish(exchange, routingKey, Buffer.from(valueInMsgPackEncoded), {
      contentType: "application/x-msgpack",
    });
  } catch (error) {
    if (error instanceof Error) {
      throw new Error("Message was NACKed by the broker:", error);
    }
  }
}

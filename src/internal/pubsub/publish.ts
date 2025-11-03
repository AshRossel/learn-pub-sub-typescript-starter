import type { ConfirmChannel } from "amqplib";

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

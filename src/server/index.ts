import amqp from "amqplib";
import process from "process";
import { publishJSON } from "../internal/pubsub/publish.js";
import { ExchangePerilDirect, PauseKey } from "../internal/routing/routing.js";
import { printServerHelp } from "../internal/gamelogic/gamelogic.js";
import { getInput } from "../internal/gamelogic/gamelogic.js";

async function main() {
  async function handleSignal() {
    try {
      console.log("The program is closing the connection and shutting down...");
      await connection.close();
    } catch (error) {
      console.error("Error closing RabbitMQ connection:", error);
    } finally {
      process.exit(0);
    }
  }

  const connectionURL = "amqp://guest:guest@localhost:5672/";
  const connection = await amqp.connect(connectionURL);
  const channel = await connection.createConfirmChannel();
  console.log("The connection was successful.");
  console.log("Starting Peril server...");
  process.on("SIGTERM", handleSignal);
  process.on("SIGINT", handleSignal);

  printServerHelp();

  while (true) {
    const words = await getInput();
    if (words.length === 0) {
      continue;
    } else if (words[0] === "pause") {
      console.log("Sending a pause message...");
      try {
        await publishJSON(channel, ExchangePerilDirect, PauseKey, {
          isPaused: true,
        });
      } catch (err) {
        console.error("Error publishing message:", err);
      }
    } else if (words[0] === "resume") {
      console.log("Sending a resume message...");
      try {
        await publishJSON(channel, ExchangePerilDirect, PauseKey, {
          isPaused: false,
        });
      } catch (err) {
        console.error("Error publishing message:", err);
      }
    } else if (words[0] === "quit") {
      console.log("Exiting...");
      break;
    } else {
      printServerHelp();
    }
  }
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});

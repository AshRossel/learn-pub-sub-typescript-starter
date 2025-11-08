import amqp from "amqplib";
import {
  clientWelcome,
  commandStatus,
  printClientHelp,
  printQuit,
} from "../internal/gamelogic/gamelogic.js";
import { SimpleQueueType, subscribeJSON } from "../internal/pubsub/consume.js";
import { ExchangePerilDirect } from "../internal/routing/routing.js";
import { PauseKey } from "../internal/routing/routing.js";
import {
  GameState,
  type PlayingState,
} from "../internal/gamelogic/gamestate.js";
import { getInput } from "../internal/gamelogic/gamelogic.js";
import { commandSpawn } from "../internal/gamelogic/spawn.js";
import { commandMove } from "../internal/gamelogic/move.js";
import { handlerPause } from "./handlers.js";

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

  const username = await clientWelcome();

  const gameState = new GameState(username);
  await subscribeJSON(
    connection,
    ExchangePerilDirect,
    `${PauseKey}.${username}`,
    PauseKey,
    SimpleQueueType.Transient,
    handlerPause(gameState)
  );

  console.log("The connection was successful.");
  console.log("Starting Peril client...");
  process.on("SIGTERM", handleSignal);
  process.on("SIGINT", handleSignal);

  while (true) {
    const words = await getInput();
    if (words.length === 0) {
      continue;
    } else if (words[0] === "spawn") {
      try {
        commandSpawn(gameState, words);
      } catch (error) {
        console.log((error as Error).message);
      }
    } else if (words[0] === "move") {
      try {
        commandMove(gameState, words);
      } catch (error) {
        console.log((error as Error).message);
      }
    } else if (words[0] === "status") {
      try {
        commandStatus(gameState);
      } catch (error) {
        console.log((error as Error).message);
      }
    } else if (words[0] === "help") {
      printClientHelp();
    } else if (words[0] === "spam") {
      console.log("Spamming not allowed yet!");
    } else if (words[0] === "quit") {
      printQuit();
      process.exit(0);
    } else {
      printClientHelp();
    }
  }
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});

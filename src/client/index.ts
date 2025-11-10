import amqp, { type ConfirmChannel } from "amqplib";
import {
  clientWelcome,
  commandStatus,
  getMaliciousLog,
  printClientHelp,
  printQuit,
} from "../internal/gamelogic/gamelogic.js";
import { SimpleQueueType, subscribeJSON } from "../internal/pubsub/consume.js";
import {
  ArmyMovesPrefix,
  ExchangePerilDirect,
  ExchangePerilTopic,
  GameLogSlug,
  WarRecognitionsPrefix,
} from "../internal/routing/routing.js";
import { PauseKey } from "../internal/routing/routing.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { getInput } from "../internal/gamelogic/gamelogic.js";
import { commandSpawn } from "../internal/gamelogic/spawn.js";
import { commandMove } from "../internal/gamelogic/move.js";
import { handlerMove, handlerPause, handlerWar } from "./handlers.js";
import { publishJSON, publishMsgPack } from "../internal/pubsub/publish.js";
import type { GameLog } from "../internal/gamelogic/logs.js";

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
  const publishChannel = await connection.createConfirmChannel();

  await subscribeJSON(
    connection,
    ExchangePerilTopic,
    `${ArmyMovesPrefix}.${username}`,
    `${ArmyMovesPrefix}.*`,
    SimpleQueueType.Transient,
    handlerMove(gameState, publishChannel)
  );

  await subscribeJSON(
    connection,
    ExchangePerilDirect,
    `${PauseKey}.${username}`,
    PauseKey,
    SimpleQueueType.Transient,
    handlerPause(gameState)
  );

  await subscribeJSON(
    connection,
    ExchangePerilTopic,
    WarRecognitionsPrefix,
    `${WarRecognitionsPrefix}.*`,
    SimpleQueueType.Durable,
    handlerWar(gameState, publishChannel)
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
        const move = commandMove(gameState, words);
        await publishJSON(
          publishChannel,
          ExchangePerilTopic,
          `${ArmyMovesPrefix}.${username}`,
          move
        );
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
      if (words[1] && typeof Number(words[1]) === "number") {
        let num = Number(words[1]);
        for (let i = 0; i < num; i++) {
          publishGameLog(publishChannel, gameState.getUsername(), getMaliciousLog());
        }
      }

      console.log("Spamming not allowed yet!");
    } else if (words[0] === "quit") {
      printQuit();
      process.exit(0);
    } else {
      printClientHelp();
    }
  }
}

export async function publishGameLog(
  publishChannel: ConfirmChannel,
  username: string,
  message: string
): Promise<void> {
  const gameLog: GameLog = {
    currentTime: new Date(),
    username,
    message,
  };

  publishMsgPack(
    publishChannel,
    ExchangePerilTopic,
    `${GameLogSlug}.${username}`,
    gameLog
  );
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});

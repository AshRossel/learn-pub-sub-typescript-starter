import { writeLog, type GameLog } from "../internal/gamelogic/logs.js";
import { AckType } from "../internal/pubsub/consume.js";

export function handlerLog() {
  return async function (gameLog: GameLog) {
    try {
      await writeLog(gameLog);
      return AckType.Ack;
    } catch (error) {
      console.log("Error logging to the file:", error);
      return AckType.NackRequeue;
    } finally {
      process.stdout.write("> ");
    }
  };
}

import type { ConfirmChannel } from "amqplib";
import type {
  ArmyMove,
  RecognitionOfWar,
} from "../internal/gamelogic/gamedata.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { type PlayingState } from "../internal/gamelogic/gamestate.js";
import { handleMove, MoveOutcome } from "../internal/gamelogic/move.js";
import { handlePause } from "../internal/gamelogic/pause.js";
import { AckType } from "../internal/pubsub/consume.js";
import { publishJSON } from "../internal/pubsub/publish.js";
import {
  ExchangePerilTopic,
  WarRecognitionsPrefix,
} from "../internal/routing/routing.js";
import { handleWar, WarOutcome } from "../internal/gamelogic/war.js";
import { publishGameLog } from "./index.js";

export function handlerPause(
  gameState: GameState
): (playState: PlayingState) => AckType {
  return function (playState: PlayingState) {
    handlePause(gameState, playState);
    process.stdout.write("> ");
    return AckType.Ack;
  };
}

export function handlerMove(
  gameState: GameState,
  publishChannel: ConfirmChannel
): (armyMove: ArmyMove) => Promise<AckType> {
  return async function (armyMove: ArmyMove): Promise<AckType> {
    const moveOutCome = handleMove(gameState, armyMove);
    try {
      switch (moveOutCome) {
        case MoveOutcome.Safe:
          return AckType.Ack;
        case MoveOutcome.MakeWar:
          const recognition: RecognitionOfWar = {
            attacker: armyMove.player,
            defender: gameState.getPlayerSnap(),
          };
          try {
            await publishJSON(
              publishChannel,
              ExchangePerilTopic,
              `${WarRecognitionsPrefix}.${gameState.getUsername()}`,
              recognition
            );
            return AckType.Ack;
          } catch (error) {
            console.error("Error publishing war recognition:", error);
            return AckType.NackRequeue;
          }
        default:
          return AckType.NackDiscard;
      }
    } finally {
      process.stdout.write("> ");
    }
  };
}

export function handlerWar(
  gameState: GameState,
  publishChannel: ConfirmChannel
) {
  return async function (war: RecognitionOfWar): Promise<AckType> {
    try {
      const warResolution = handleWar(gameState, war);

      let loser: string = "";
      let winner: string = "";
      let attacker: string = "";
      let defender: string = "";

      if (
        warResolution.result === WarOutcome.YouWon ||
        warResolution.result === WarOutcome.OpponentWon
      ) {
        loser = warResolution.loser;
        winner = warResolution.winner;
      } else if (warResolution.result === WarOutcome.Draw) {
        attacker = warResolution.attacker;
        defender = warResolution.defender;
      }

      const warOutcome = warResolution.result;
      switch (warOutcome) {
        case WarOutcome.NotInvolved:
          return AckType.NackRequeue;
        case WarOutcome.YouWon:
        case WarOutcome.OpponentWon:
          try {
            publishGameLog(
              publishChannel,
              gameState.getUsername(),
              `${winner} won a war against ${loser}`
            );
            return AckType.Ack;
          } catch (error) {
            console.log("Error publishing the log:", error);
            return AckType.NackRequeue;
          }

        case WarOutcome.Draw:
          try {
            publishGameLog(
              publishChannel,
              gameState.getUsername(),
              `$A war between ${attacker} and ${defender} resulted in a draw`
            );
            return AckType.Ack;
          } catch (error) {
            console.log("Error publishing the log:", error);
            AckType.NackRequeue;
          }

        case WarOutcome.NoUnits:
          return AckType.Ack;
        default:
          const unreachable: never = warOutcome;
          console.log("Unexpected war resolution: ", unreachable);
          return AckType.NackDiscard;
      }
    } finally {
      process.stdout.write("> ");
    }
  };
}

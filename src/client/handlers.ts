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

export function handlerWar(gameState: GameState) {
  return async function (war: RecognitionOfWar): Promise<AckType> {
    try {
      const warOutcome = handleWar(gameState, war).result;
      switch (warOutcome) {
        case WarOutcome.NotInvolved:
          return AckType.NackRequeue;
        case WarOutcome.NoUnits:
        case WarOutcome.YouWon:
        case WarOutcome.OpponentWon:
        case WarOutcome.Draw:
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

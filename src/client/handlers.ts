import type { ArmyMove } from "../internal/gamelogic/gamedata.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { type PlayingState } from "../internal/gamelogic/gamestate.js";
import { handleMove, MoveOutcome } from "../internal/gamelogic/move.js";
import { handlePause } from "../internal/gamelogic/pause.js";
import { AckType } from "../internal/pubsub/consume.js";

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
  gameState: GameState
): (armyMove: ArmyMove) => AckType {
  return function (armyMove: ArmyMove): AckType {
    const moveOutCome = handleMove(gameState, armyMove);
    try {
      switch (moveOutCome) {
        case MoveOutcome.Safe:
        case MoveOutcome.MakeWar:
          return AckType.Ack;
        default:
          return AckType.NackDiscard;
      }
    } finally {
      process.stdout.write("> ");
    }
  };
}

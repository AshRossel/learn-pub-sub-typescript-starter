import type { ArmyMove } from "../internal/gamelogic/gamedata.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { type PlayingState } from "../internal/gamelogic/gamestate.js";
import { handleMove } from "../internal/gamelogic/move.js";
import { handlePause } from "../internal/gamelogic/pause.js";

export function handlerPause(
  gameState: GameState
): (playState: PlayingState) => void {
  return function (playState: PlayingState) {
    handlePause(gameState, playState);
    process.stdout.write("> ");
  };
}

export function handlerMove(
  gameState: GameState
): (armyMove: ArmyMove) => void {
  return function (armyMove: ArmyMove) {
    handleMove(gameState, armyMove);
    console.log(
      `Moved ${armyMove.units.length} units to ${armyMove.toLocation}`
    );
    process.stdout.write("> ");
  };
}

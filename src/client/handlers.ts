import { GameState } from "../internal/gamelogic/gamestate.js";
import { type PlayingState } from "../internal/gamelogic/gamestate.js";
import { handlePause } from "../internal/gamelogic/pause.js";

export function handlerPause(gameState: GameState): (playState: PlayingState) => void {
  return function (playState: PlayingState) {
    handlePause(gameState, playState);
    process.stdout.write("> ");
  };
}

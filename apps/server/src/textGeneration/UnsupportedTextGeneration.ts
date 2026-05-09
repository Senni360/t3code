import { TextGenerationError } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import type {
  BranchNameGenerationInput,
  CommitMessageGenerationInput,
  PrContentGenerationInput,
  TextGenerationShape,
  ThreadTitleGenerationInput,
} from "./TextGeneration.ts";

export function makeUnsupportedTextGeneration(provider: string): TextGenerationShape {
  const unsupported = (operation: string) =>
    Effect.fail(
      new TextGenerationError({
        operation,
        detail: `${provider} does not support T3 Code text-generation helper operations yet.`,
      }),
    );

  return {
    generateCommitMessage: (_input: CommitMessageGenerationInput) =>
      unsupported("generateCommitMessage"),
    generatePrContent: (_input: PrContentGenerationInput) => unsupported("generatePrContent"),
    generateBranchName: (_input: BranchNameGenerationInput) => unsupported("generateBranchName"),
    generateThreadTitle: (_input: ThreadTitleGenerationInput) => unsupported("generateThreadTitle"),
  };
}

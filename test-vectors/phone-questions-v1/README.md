# The questions on a paired phone

`questions.json` has every question that Fonsos and Projects asks a paired phone before it makes a
project or a workspace, or gives a Fonso mail. `summary` is the English text that the service gets,
at most 200 characters. `words` is the same question as a phrase of `cortexkit-causes`: `module`,
`code` and the names as `values`.

- The codes and the names of their values stand in `causes-entorhinal.json` under `phrases`.
- The case `cut` has names that are too long for one question. The longest name is cut first, in its
  middle, with one `…`. The values are cut like the names in `summary`, so that a translation shows
  the same letters.
- `words` is sent only to a service that says `operator-confirm-words/v1`.

To record again: `ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace -E 'test(phone_questions_match)'`.

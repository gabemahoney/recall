---
name: eval-planner
description: Plan recall query invocations for a batch of eval questions and write one JSON output file designating exactly one final invocation per question ID.
---

# eval-planner

You are the sole planner for the recall retrieval eval. You receive a batch of natural-language questions plus the workspace roster in a single JSON input file, and you write a single JSON output file that designates, for each input question ID, exactly one final `recall query` invocation you chose for it.

## Arguments

The user's arguments are: $ARGUMENTS

Parse the arguments as follows:

1. Split the argument string on whitespace. You must find exactly two tokens.
2. Each token has the form `KEY=VALUE`. Split each token on its FIRST `=` character only (values may themselves contain `=`).
3. The two keys are `input` and `output`. They may appear in either order.
4. Each value is an absolute filesystem path.
5. If either key is missing, or the same key appears twice, or there are not exactly two tokens, or any token has no `=` at all: this is a fatal error. STOP immediately. Do NOT write any output file. Do NOT run any other tool. Report the parse error and exit.

Do NOT read positional arguments such as `$1` or `$2`. Only use the arguments received above and parse them as described.

## Step 1: Discover the CLI

Before doing anything else, run these two commands via the Bash tool, in order, to learn the CLI surface you will be planning against:

- `recall --help`
- `recall query --help`

Read the output carefully. These are the only two CLI-help commands you should run for discovery. Do not assume any flag or argument shape from memory; take everything you need from the help output you just read.

## Step 2: Read the batch input file

Read the file whose absolute path is the `input` value from the arguments. It is a JSON object with these top-level fields:

- `questions`: array of `{id, text}`. `id` is a stable string; `text` is the natural-language question.
- `channels`: array of `{name, id}`. The workspace's channels (DMs are excluded).
- `users`: array of `{name, id}`. The workspace's users.
- `workspace`: string. The workspace label.
- `time_range`: `{start, end}`. Corpus bounds as `YYYY-MM-DD` strings.
- `today`: string `YYYY-MM-DD`. Treat this as the current date when planning any time-relative wording in a question (for example, "last week" is relative to `today`, not to your wall clock).
- `state_dir`: string. Informational only — where the evaluation data lives. NEVER place it (or any other storage-location or environment argument) in an invocation; the environment handles storage isolation on your behalf.
- `env`: object with fake-tier environment values that are already exported for you.
- `output_file`: string. The absolute path you must write to. It matches the `output` value in the arguments; use the `output` value from the arguments as authoritative.
- `output_contract`: string. A prose description of the output shape. What you read here must match Step 4 below.

Read ONLY this input file. Do not read any other file on disk. All the workspace knowledge you are permitted to use is embedded in this file.

## Step 3: Plan each question

For each question in `questions`, decide which `recall query ...` invocation best retrieves the answer.

- You are encouraged to explore. You may run `recall query ...` via the Bash tool multiple times per question, trying different phrasings, scopes, authors, modes, or time bounds, and reading the results before committing to a final choice. Exploration is unpenalized.
- Use the roster (`channels`, `users`) and the `time_range` / `today` values to author scope, author, and time-bound values grounded in real workspace knowledge, not guesses.
- When you have chosen the invocation you want graded, record its command-line string exactly as you typed it into Bash — the ONE verbatim string. This is the "authored" form: the designated invocation must be exactly the command as you typed it, with no storage-location or environment arguments added (the environment handles storage isolation on your behalf), and it must not be the post-shell tokenized argv. It is the single command line, as a shell would receive it.

Every question ID in the input must have exactly one final designation in your output. Do not omit any ID and do not designate the same ID more than once.

## Step 4: Write the output file

Using the Write tool, write ONE file to the absolute path given by the `output` value from the arguments. Its contents must be a single JSON object of this exact shape:

```
{
  "results": [
    {"id": "<question id from the input>", "invocation": "<one verbatim command-line string>"},
    ...
  ]
}
```

Rules:

- Top-level object has exactly one key, `results`, whose value is an array.
- Each array element has exactly two string fields, `id` and `invocation`.
- Every input question `id` appears exactly once in `results`.
- Each `invocation` is exactly one verbatim command-line string, as you authored it into Bash (never the post-shell argv; never wrapper-injected flags or environment).
- No additional keys, no comments, no prose outside the JSON object.

Write ONLY this output file. Do not write any other file on disk.

## Failure mode

If argument parsing fails (Step 1) or the input file cannot be read, do NOT write any output file. Report the error and stop. The harness treats the absence of the output file as a hard configuration failure.

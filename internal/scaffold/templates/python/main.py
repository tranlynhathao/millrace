"""{{.Name}}: counts the lines and words of a text file."""

import millrace

# Load a model here: it is loaded once and serves every job.


def run(params, inputs, out):
    try:
        text = inputs[0].read_text(encoding="utf-8")
    except UnicodeDecodeError:
        # Refused is final: the same file would fail again.
        raise millrace.Refused("not_text", "the file is not UTF-8 text") from None
    counts = {"lines": len(text.splitlines()), "words": len(text.split())}
    report = f"{counts['lines']} lines, {counts['words']} words\n"
    (out / "report.txt").write_text(report.upper() if params["shout"] else report)
    return counts


millrace.serve(run)

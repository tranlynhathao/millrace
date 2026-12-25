"""Text out of a PDF, with PDFium."""

import pypdfium2 as pdfium

import millrace

MOST_CHARACTERS = 10_000_000


def run(params, inputs, out):
    try:
        document = pdfium.PdfDocument(inputs[0])
    except pdfium.PdfiumError:
        raise millrace.Refused("unreadable_pdf", "the file cannot be read as a PDF, or it needs a password") from None
    with document:
        pages, first = len(document), params["first_page"]
        if first > pages:
            raise millrace.Refused("no_such_page", f"the file has {pages} pages")
        last = min(pages, first - 1 + params["max_pages"])
        print(f"pages in the file: {pages}, reading {first} to {last}")
        texts, characters = [], 0
        for number in range(first - 1, last):
            page = document[number]
            text = page.get_textpage().get_text_bounded().replace("\r\n", "\n")
            page.close()
            characters += len(text)
            if characters > MOST_CHARACTERS:
                raise millrace.Refused("too_much_text", f"more than {MOST_CHARACTERS} characters")
            texts.append(text)
            millrace.progress(100 * len(texts) / (last - first + 1))
    (out / "text.txt").write_text("\f".join(texts), encoding="utf-8", errors="replace")
    return {"pages": pages, "read": len(texts), "characters": characters}


millrace.serve(run)

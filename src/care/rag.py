"""Plain Python for the RAG part: chunking, answer checks and failure triage."""
import hashlib
import re

NO_ANSWER = "NOT_IN_DOCUMENTS"


def chunk_document(doc, max_words=120, overlap=20):
    """Split one section. chunk_id is stable, so an edit updates a row instead of adding one."""
    if not 0 <= overlap < max_words:
        raise ValueError("overlap must be smaller than max_words")
    words = doc["body"].split()
    step, chunks, start = max_words - overlap, [], 0
    while True:
        text = f"{doc['title']}. {' '.join(words[start:start + max_words])}"
        chunks.append({"chunk_id": f"{doc['section_id']}#{len(chunks)}",
                       "section_id": doc["section_id"], "programme": doc["programme"],
                       "chunk_text": text,
                       "content_hash": hashlib.sha256(text.encode()).hexdigest()})
        if start + max_words >= len(words):
            return chunks
        start += step


def contains_fact(text, fact):
    """Whole-number match, so that '12' is not found inside '112'."""
    return re.search(rf"(?<!\d){re.escape(str(fact))}(?!\d)", text or "") is not None


def recall_at_k(rows):
    """Share of answerable questions whose right section was retrieved."""
    answerable = [r for r in rows if r["gold_section_id"]]
    if not answerable:
        return 0.0
    return sum(r["gold_section_id"] in r["retrieved_ids"] for r in answerable) / len(answerable)


def triage(gold_section_id, expected_fact, source_text, retrieved, answer):
    """Name the first layer that broke. `retrieved` is a list of (section_id, text)."""
    if gold_section_id is None:
        return "correct" if NO_ANSWER in (answer or "") else "model_response"
    if not contains_fact(source_text, expected_fact):
        return "source_data"
    if not any(s == gold_section_id and contains_fact(t, expected_fact) for s, t in retrieved):
        return "retrieval"
    return "correct" if contains_fact(answer, expected_fact) else "model_response"

import pytest

from care.rag import NO_ANSWER, chunk_document, contains_fact, recall_at_k, triage
from care.synthetic import make_batch, make_documents, make_questions

DOC = {"section_id": "s", "programme": "P", "title": "T", "body": " ".join(str(i) for i in range(250))}


def test_chunks_cover_everything_and_ids_are_stable():
    chunks = chunk_document(DOC)
    assert [c["chunk_id"] for c in chunks] == ["s#0", "s#1", "s#2"]
    assert chunks == chunk_document(DOC)
    assert set(" ".join(c["chunk_text"] for c in chunks).split()) >= set(DOC["body"].split())


def test_overlap_must_be_smaller_than_the_chunk():
    with pytest.raises(ValueError):
        chunk_document(DOC, max_words=10, overlap=10)


def test_numbers_match_whole():
    assert contains_fact("within 12 hours", "12")
    assert not contains_fact("within 112 hours", "12")


@pytest.mark.parametrize("source,retrieved,answer,expected", [
    ("call in ? hours", [("s", "call in ? hours")], "unknown", "source_data"),
    ("call in 12 hours", [("other", "12")], "12", "retrieval"),
    ("call in 12 hours", [("s", "call in 12 hours")], "24", "model_response"),
    ("call in 12 hours", [("s", "call in 12 hours")], "12 hours", "correct"),
])
def test_triage_names_the_first_broken_layer(source, retrieved, answer, expected):
    assert triage("s", "12", source, retrieved, answer) == expected


def test_unanswerable_questions_must_be_refused():
    assert triage(None, None, "", [], NO_ANSWER) == "correct"
    assert triage(None, None, "", [], "It costs 50") == "model_response"


def test_recall_ignores_unanswerable_questions():
    rows = [{"gold_section_id": "a", "retrieved_ids": ["a"]}, {"gold_section_id": "b", "retrieved_ids": ["a"]},
            {"gold_section_id": None, "retrieved_ids": []}]
    assert recall_at_k(rows) == 0.5


@pytest.mark.parametrize("batch", [1, 2])
def test_every_answerable_question_has_its_fact_in_the_documents(batch):
    docs = {d["section_id"]: d["body"] for d in make_documents(batch)}
    questions = make_questions(batch)
    assert len(questions) == 40
    for q in questions:
        if q["gold_section_id"]:
            assert contains_fact(docs[q["gold_section_id"]], q["expected_fact"])


def test_batches_are_repeatable_and_do_not_overlap():
    one, two = make_batch(1, 200), make_batch(2, 200)
    assert one == make_batch(1, 200)
    ids = lambda b: {e["encounter_id"] for e in b["encounters"]}
    assert two["encounters"] and not ids(one) & ids(two)

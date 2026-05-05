"""
spaCy-based named entity recognition for transcript segments.

spaCy is in the [workers] optional extra — this module must only be imported
by worker processes, not by the API or CPU-only pipeline scripts.
"""

import importlib.metadata
import logging

logger = logging.getLogger(__name__)

# Entity types extracted in v1.  Covers the named entities most useful
# for video search (people, organisations, geopolitical/location names).
ENTITY_LABELS = {"PERSON", "ORG", "GPE", "LOC"}


class NERExtractor:
    """
    Wraps a spaCy pipeline for named entity extraction from text.

    Uses en_core_web_sm by default — lightweight (~12 MB), fast on CPU,
    and sufficient for PERSON/ORG/GPE/LOC in v1.

    Only the NER component is used; tok2vec and parser are disabled at
    load time to reduce latency.
    """

    def __init__(self, model_name: str = "en_core_web_sm") -> None:
        # Deferred import — spacy is a [workers] extra.
        import spacy  # noqa: PLC0415

        self.model_name = model_name
        self.model_version = _spacy_version()

        logger.info(f"Loading spaCy model: {model_name}")
        # Disable unused pipeline components for faster inference.
        self._nlp = spacy.load(model_name, disable=["parser", "lemmatizer"])
        logger.info("spaCy model ready")

    def extract(self, text: str) -> list:
        """
        Extract named entities from *text*.

        Returns a list of NamedEntity instances filtered to ENTITY_LABELS
        (PERSON, ORG, GPE, LOC).  Returns an empty list for blank text or
        text that contains no matching entities.
        """
        from src.schemas import NamedEntity  # noqa: PLC0415

        if not text.strip():
            return []

        doc = self._nlp(text)
        return [
            NamedEntity(
                text=ent.text,
                label=ent.label_,
                start_char=ent.start_char,
                end_char=ent.end_char,
            )
            for ent in doc.ents
            if ent.label_ in ENTITY_LABELS
        ]


def _spacy_version() -> str:
    try:
        return importlib.metadata.version("spacy")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"

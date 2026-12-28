"""Exchangeable 3-tier article extraction & reproducible evaluation package."""

from caatch_ingestion.extraction.dataset import (
    DatasetManifest,
    EvaluationReport,
    LabeledArticleExample,
    evaluate_extractor,
    export_jsonl_dataset,
    generate_extraction_dataset,
)
from caatch_ingestion.extraction.extractor import (
    ArticleLinkExtractor,
    LocalRuleExtractor,
    compute_simhash,
    extract_clean_article,
    hamming_distance,
)
from caatch_ingestion.extraction.models import (
    CleanedArticle,
    ExtractedEntity,
    ExtractedRelation,
    ExtractionConfig,
    ExtractionResult,
    LLMProviderConfig,
)
from caatch_ingestion.extraction.providers import (
    AnthropicLLMProvider,
    GeminiLLMProvider,
    LLMExtractorProvider,
    NullLLMProvider,
    OllamaLLMProvider,
    OpenAICompatibleLLMProvider,
    build_llm_provider,
    list_llm_providers,
    register_llm_provider,
)

__all__ = [
    "AnthropicLLMProvider",
    "ArticleLinkExtractor",
    "CleanedArticle",
    "DatasetManifest",
    "EvaluationReport",
    "ExtractedEntity",
    "ExtractedRelation",
    "ExtractionConfig",
    "ExtractionResult",
    "GeminiLLMProvider",
    "LLMExtractorProvider",
    "LLMProviderConfig",
    "LabeledArticleExample",
    "LocalRuleExtractor",
    "NullLLMProvider",
    "OllamaLLMProvider",
    "OpenAICompatibleLLMProvider",
    "build_llm_provider",
    "compute_simhash",
    "evaluate_extractor",
    "export_jsonl_dataset",
    "extract_clean_article",
    "generate_extraction_dataset",
    "hamming_distance",
    "list_llm_providers",
    "register_llm_provider",
]

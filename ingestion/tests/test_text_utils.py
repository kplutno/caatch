"""Comprehensive edge-case tests for display text & HTML entity sanitization."""

from caatch_ingestion.text_utils import clean_display_text


def test_decodes_cyrillic_hex_entities_and_truncated_tail() -> None:
    raw = (
        "&#x41B;&#x430;&#x432;&#x440;&#x43E;&#x432;: "
        "&#x432;&#x438;&#x43C;&#x43E;&#x433;&#x438; "
        "&#x420;&#x43E;&#x441;&#x456;&#x457; &#x43F;&#x440;&#x43E; "
        "&#x41D;&#x410;&#x422;&#x41E; &#x437;&#x430;&#x43B;&#x4…"
    )
    cleaned = clean_display_text(raw)
    assert cleaned == "Лавров: вимоги Росії про НАТО зал…"
    assert "&#" not in cleaned


def test_decodes_before_truncating_so_long_entity_titles_keep_full_text() -> None:
    # 30 Cyrillic chars encoded as 210 chars of &#x...; entities — must NOT truncate at 200 raw chars!
    ukrainian = "Лавров: вимоги Росії про НАТО залишаються незмінними"
    encoded = "".join(f"&#x{ord(ch):X};" if ord(ch) > 127 else ch for ch in ukrainian)
    assert len(encoded) > 200
    assert clean_display_text(encoded, max_len=200) == ukrainian


def test_handles_double_and_triple_encoded_entities() -> None:
    assert (
        clean_display_text(
            "Answers to&amp;#xA0;media &amp;amp; press &amp;quot;questions&amp;quot;"
        )
        == 'Answers to media & press "questions"'
    )
    assert (
        clean_display_text("Tusk&amp;#39;s plan &amp;mdash; Poland&#x2019;s budget")
        == "Tusk's plan — Poland’s budget"
    )


def test_handles_gdelt_csv_double_quoting_artifacts() -> None:
    assert (
        clean_display_text(
            '"""007"", ""Dr House"", ""Mission&#xA0;: Impossible""&#x2026; Voici les films'
        )
        == '"007", "Dr House", "Mission : Impossible"… Voici les films'
    )
    assert (
        clean_display_text(
            '"Poczta Polska kupuje Orlen Paczk&#x119;. Obajtek: ""bez sensu"""""'
        )
        == 'Poczta Polska kupuje Orlen Paczkę. Obajtek: "bez sensu"'
    )
    assert (
        clean_display_text(
            '"""A Diego Maradona lo mataron"": La reacci&#xF3;n de la prensa'
        )
        == '"A Diego Maradona lo mataron": La reacción de la prensa'
    )


def test_strips_html_tags_without_splitting_words_and_rejects_iframes() -> None:
    assert (
        clean_display_text("<span>Mamdani Approves Record Arts Budget</span>")
        == "Mamdani Approves Record Arts Budget"
    )
    assert (
        clean_display_text("New De Beers a<b></b>nd the Synthetic Light at the Tunnel")
        == "New De Beers and the Synthetic Light at the Tunnel"
    )
    assert (
        clean_display_text("Carlos Alcaraz defeats Zverev 6–2, 7–6<sup>(9–7)</sup>")
        == "Carlos Alcaraz defeats Zverev 6–2, 7–6(9–7)"
    )
    assert (
        clean_display_text(
            '"<iframe src=""https://www.facebook.com/plugins/video.php?height=314'
        )
        == ""
    )


def test_strips_zero_width_chars_and_preserves_legitimate_ampersands() -> None:
    assert (
        clean_display_text("Ukraina obawia się, że \u200b\u200batak USA na\u00a0Kubę")
        == "Ukraina obawia się, że atak USA na Kubę"
    )
    assert (
        clean_display_text("AT&T and R&D investment in Johnson & Johnson")
        == "AT&T and R&D investment in Johnson & Johnson"
    )
    assert (
        clean_display_text("Polish headline cut off &amp") == "Polish headline cut off"
    )
    assert clean_display_text("Cut off numeric &#x1F6") == "Cut off numeric"

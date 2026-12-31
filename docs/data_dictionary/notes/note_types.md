# Note types

These are the valid values of `noteType` in the [NotesMetadata](../tables.md#notesmetadata) table. They come from the
document type field (TXA-2) of the HL7 `MDM^T02` and `MDM^T08` messages that EPIC sends when a note is created or edited.

EMAP stores the type exactly as it arrives. It doesn't expand the name, change its case, or reject or flag a type that
isn't listed here.

**The meanings below are inferred from the names and have not been confirmed against EPIC.** "Likely" means the name is
close to plain English; "Guess" means an abbreviation has been interpreted.

| Note type | Meaning | Confidence |
|:---|:---|:---|
| `AN Preproc` | Anaesthetic assessment before a procedure | Guess: "AN" read as anaesthetic |
| `CONSULT` | Consultation by another team or specialty | Likely |
| `Disch Summ` | Discharge summary | Likely |
| `ED Clin Note` | Emergency department clinical note | Likely |
| `ICU WR` | Intensive care unit ward round | Guess: "WR" read as ward round |
| `Nursing` | Nursing note | Likely |
| `Plan of care` | Plan of care | Likely |
| `PRE-PROCEDU` | Note made before a procedure; the name looks cut short | Likely |
| `Pre-Proc` | Note made before a procedure | Likely |
| `PROGRESS` | Progress note | Likely |
| `Research Not` | Research note; the name looks cut short | Likely |
| `SACT Note` | Systemic anti-cancer therapy note | Guess: "SACT" read as systemic anti-cancer therapy |
| `wr` | Ward round | Guess: "wr" read as ward round |

## Still to confirm

- The meanings above.
- How `AN Preproc`, `Pre-Proc` and `PRE-PROCEDU` differ, and how `wr` differs from `ICU WR`.
- The exact capitals and spacing in real messages. Queries that match on `noteType` need the exact text.

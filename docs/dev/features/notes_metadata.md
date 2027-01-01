# Notes metadata

EMAP stores metadata about clinical notes (not the note text) from `MDM^T02` and `MDM^T08` HL7 messages.
The `hl7-reader` parses these into a `NotesMetadataMessage`, which `core` saves to the **NotesMetadata** table.

## Field mapping

| `NotesMetadataMessage` | HL7 field | If the HL7 field is empty |
|------------------------|-----------|---------------------------|
| `notesMetadataId`      | TXA-12 (unique document number) | Left null, and `core` fails to save the note |
| `noteType`             | TXA-2     | No fallback |
| `startedDatetime`      | TXA-6     | Message timestamp |
| `lastEditDatetime`     | TXA-4     | Message timestamp |
| `editorRole`           | Not parsed yet | Always null |

`notesMetadataId` is saved as `internalId` in the **NotesMetadata** table. `core` uses it to decide whether a message
updates an existing note or creates a new one.

## Open question: is TXA-12 the right note ID?

**Status: not confirmed.** TXA-12 is very likely correct, but this has not been checked against real messages or
with the Epic interface team.

Why it looks right:

- HL7 defines TXA-12 as the "unique document number", assigned by the sending system.
- It is the only field in the TXA segments of our test messages that looks like a document ID.
- The values in the test messages are whole numbers, which suits the `Long` field.

What could be wrong:

- Epic can have both a note ID and a note contact serial number, which may identify a single version of a note.
  EMAP needs the ID that stays the same when a note is edited. If TXA-12 changes with each edit, every edit would be
  saved as a new note instead of updating the existing one.
- A non-numeric value would cause an error when the message is parsed.
- The test messages can't settle this, because the T02 and T08 examples are for different notes.

How to check, using either of these:

- Find a real T02 message and a later T08 message for the same note, and see whether TXA-12 is the same in both.
- Ask the Epic interface team: "In MDM T02 and T08 messages, is TXA-12 the note ID, does it stay the same across
  edits, and is it always present and numeric?"

## Open question: can TXA-24 provide the editor role?

In the test messages, TXA-24 contains values such as `FY1D` and `SpR3`, which look like staff grades.
If the Epic interface team confirms this, it could be used to fill `editorRole`.

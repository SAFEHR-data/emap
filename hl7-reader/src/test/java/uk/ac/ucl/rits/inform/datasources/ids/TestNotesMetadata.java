package uk.ac.ucl.rits.inform.datasources.ids;

import ca.uhn.hl7v2.model.v26.message.MDM_T02;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import uk.ac.ucl.rits.inform.interchange.NotesMetadataMessage;
import uk.ac.ucl.rits.inform.interchange.EmapOperationMessage;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Test EPIC Patient Notes metadata processing.
 * @author Sarah Keating
 */
@ActiveProfiles("test")
@SpringBootTest
public class TestNotesMetadata extends TestHl7MessageStream {
    private static final String FILE_TEMPLATE = "NotesMetadata/%s.txt";
    private static final String MRN = "40800000";
    private static final Instant START_TIME = Instant.parse("2013-02-14T09:00:00Z");
    private static final Instant EDIT_TIME = Instant.parse("2013-02-14T09:00:00Z");
    private static final Instant MSG_TIME = Instant.parse("2013-02-14T10:00:00Z");
    private static final String EPIC = "EPIC";
    private static final String DOCUMENT_TYPE = "ICU WR";
    private static final String VISIT_NUMBER = "123412341234";
    private static final Instant T08_START_TIME = Instant.parse("2021-09-01T06:00:48Z");
    private static final Instant T08_EDIT_TIME = Instant.parse("2021-09-01T22:00:00Z");
    private static final String T08_DOCUMENT_TYPE = "PROGRESS";
    

    /**
     * Read the notes from a tested HL7 message
     * 
     * @param fileName       file name to read
     * @return               a NotesMetadataMessage (an interchange)
     * @throws Exception
     */
    NotesMetadataMessage getNotesMetadata(String fileName) throws Exception {
        List<? extends EmapOperationMessage> msgs = null;
        try {
            msgs = processSingleMessage(String.format(FILE_TEMPLATE, fileName));
        } catch (Exception e) {
            throw e;
        }

        assert msgs != null;
        // filter out any implied ADT messages
        return msgs.stream()
                .filter(msg -> (msg instanceof NotesMetadataMessage))
                .map(o -> (NotesMetadataMessage) o)
                .findFirst()
                .orElseThrow();
    }

    /**
     * Given that nothing has been parsed before
     * When an TXA segment is encountered it should be parsed
     * @throws Exception shouldn't happen
     */
    @Test
    void testSingleNoteProcessed() throws Exception {
        NotesMetadataMessage notesMetadataMessage = getNotesMetadata("minimal");
        assertEquals(MRN, notesMetadataMessage.getMrn());
        assertEquals(EPIC, notesMetadataMessage.getSourceSystem());
        assertEquals(START_TIME, notesMetadataMessage.getStartedDatetime());
        assertEquals(EDIT_TIME, notesMetadataMessage.getLastEditDatetime());
        assertEquals(VISIT_NUMBER, notesMetadataMessage.getVisitNumber());
        assertEquals(DOCUMENT_TYPE, notesMetadataMessage.getNoteType());
    }

    /**
     * If the dates are missing on the TXA segment use the main date of the message.
     * @throws Exception shouldn't happen
     */
    @Test
    void testMissingDate() throws Exception {
        NotesMetadataMessage notesMetadataMessage = getNotesMetadata("missing_date");
        assertEquals(MRN, notesMetadataMessage.getMrn());
        assertEquals(EPIC, notesMetadataMessage.getSourceSystem());
        assertEquals(MSG_TIME, notesMetadataMessage.getStartedDatetime());
        assertEquals(VISIT_NUMBER, notesMetadataMessage.getVisitNumber());
        assertEquals(DOCUMENT_TYPE, notesMetadataMessage.getNoteType());
        assertNotNull(notesMetadataMessage.getLastEditDatetime());
        assertEquals(MSG_TIME, notesMetadataMessage.getLastEditDatetime());
    }

    /**
     * Given that nothing has been parsed before
     * When an TXA segment is encountered it should be parsed
     * @throws Exception shouldn't happen
     */
    @Test
    void testSingleT08NoteProcessed() throws Exception {
        NotesMetadataMessage notesMetadataMessage = getNotesMetadata("minimal_T08");
        assertEquals(MRN, notesMetadataMessage.getMrn());
        assertEquals(EPIC, notesMetadataMessage.getSourceSystem());
        assertEquals(T08_START_TIME, notesMetadataMessage.getStartedDatetime());
        assertEquals(T08_EDIT_TIME, notesMetadataMessage.getLastEditDatetime());
        assertEquals(VISIT_NUMBER, notesMetadataMessage.getVisitNumber());
        assertEquals(T08_DOCUMENT_TYPE, notesMetadataMessage.getNoteType());
    }

    /**
     * Build notes metadata from the T08 message, with its edit date time (TXA-8) replaced.
     * @param editDateTime new content of TXA-8
     * @return the notes metadata message
     * @throws Exception shouldn't happen
     */
    private NotesMetadataMessage getT08WithEditDateTime(String editDateTime) throws Exception {
        String original = HL7Utils.readHl7FromResource(String.format(FILE_TEMPLATE, "minimal_T08"));
        String hl7 = original.replace("||20210901230000|", "||" + editDateTime + "|");
        assertNotEquals(original, hl7);
        return new NotesMetadataFactory().buildNotesMetadata("42", (MDM_T02) HL7Utils.parseHl7String(hl7));
    }

    /**
     * Given that the edit date time (TXA-8) is empty but the activity date time (TXA-4) is not
     * When the message is parsed
     * Then the last edit time should be the activity date time, not the message time
     * @throws Exception shouldn't happen
     */
    @Test
    void testMissingEditDateFallsBackToActivityDate() throws Exception {
        assertEquals(T08_START_TIME, getT08WithEditDateTime("").getLastEditDatetime());
    }

    /**
     * Given that the edit date time (TXA-8) repeats
     * When the message is parsed
     * Then the last edit time should be the latest repetition, whatever order they are in
     * @throws Exception shouldn't happen
     */
    @Test
    void testLatestRepeatedEditDateUsed() throws Exception {
        assertEquals(T08_EDIT_TIME, getT08WithEditDateTime("20210901120000~20210901230000").getLastEditDatetime());
        assertEquals(T08_EDIT_TIME, getT08WithEditDateTime("20210901230000~20210901120000").getLastEditDatetime());
    }
}

package uk.ac.ucl.rits.inform.datasources.ids.hl7.parser;

import java.time.Instant;

import ca.uhn.hl7v2.HL7Exception;
import ca.uhn.hl7v2.model.v26.datatype.DTM;
import ca.uhn.hl7v2.model.v26.segment.TXA;
import uk.ac.ucl.rits.inform.datasources.ids.HL7Utils;

/**
 * Wrapper around the HAPI parser's TXA segment object, to make it easier to use.
 * Other methods could be added: see https://hapifhir.github.io/hapi-hl7v2/v27/apidocs/ca/uhn/hl7v2/model/v27/segment/TXA.html
 * e.g. TXA-2 Document type
 */
interface TXAWrap {
    /**
     * How to get the TXA segment.
     * @return the TXA segment
     */
    TXA getTXA();

    /**
     * @return TXA-2 the document type/or what I have called the noteType
     * @throws HL7Exception if HAPI does
     */
    default String getNotesMetadataTypeString() throws HL7Exception {
        return getTXA().getDocumentType().toString();
    }

    /**
     * @return TXA-6 Originating date time
     * @throws HL7Exception if HAPI does
     */
    default Instant getNotesMetadataOriginatingInstant() throws HL7Exception {
        return HL7Utils.interpretLocalTime(getTXA().getOriginationDateTime());
    }

    /**
     * @return TXA-4 activity date time
     * @throws HL7Exception if HAPI does
     */
    default Instant getNotesMetadataActivityInstant() throws HL7Exception {
        return HL7Utils.interpretLocalTime(getTXA().getActivityDateTime());
    }

    /**
     * TXA-8 can repeat, and the order of the repetitions isn't guaranteed, so use the latest one.
     * @return latest TXA-8 edit date time, or null if there isn't one
     * @throws HL7Exception if HAPI does
     */
    default Instant getNotesMetadataLatestEditInstant() throws HL7Exception {
        Instant latest = null;
        for (DTM editDateTime : getTXA().getEditDateTime()) {
            Instant edited = HL7Utils.interpretLocalTime(editDateTime);
            if (edited != null && (latest == null || edited.isAfter(latest))) {
                latest = edited;
            }
        }
        return latest;
    }

    /**
     * @return TXA-12 unique document number
     * @throws HL7Exception if HAPI does
     */
    default Long getNotesMetadataId() throws HL7Exception {
        String id = getTXA().getUniqueDocumentNumber().getEntityIdentifier().getValue();
        return id == null || id.isEmpty() ? null : Long.valueOf(id);
    }
}

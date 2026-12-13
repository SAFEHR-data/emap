# HL7 field mapping: location and channel ID

The meaning of field OBR-13 depends on whether the variable in question has channels.
It does not depend on the source of the message (monitor or ventilator), as you might have expected.

Whether a variable has channels is specified by the metadata file:
[Carescape parameters.csv](../../../waveform-reader/src/main/resources/source-metadata/Carescape%20parameters.csv).

All Servo-U (ventilator) variables DO NOT have channels.
Most Carescape (monitor) variables DO have channels. 52921 is an exception which does not have channels.

Example values:
* Source location: `UCHT03ICUBED11`
* Channel ID: `1`

| Variable type              | PV1-3            | OBR-10                      | OBR-13            |
|----------------------------|------------------|-----------------------------|-------------------|
| Variables WITH channels    | Source location  | Source location | Channel ID        |
| Variables WITHOUT channels | Source location  | Source location | Source location   |

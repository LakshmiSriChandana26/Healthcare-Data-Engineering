CREATE TABLE [edw].[FactPatientAllergy] (
    [PatientAllergyFactKey] BIGINT        NOT NULL,
    [SourceRowID]           BIGINT        NOT NULL,
    [PatientKey]            BIGINT        NOT NULL,
    [AllergyKey]            BIGINT        NOT NULL,
    [EncounterID]           VARCHAR (100) NULL,
    [StartDate]             DATE          NULL,
    [StopDate]              DATE          NULL,
    [AllergyCode]           VARCHAR (100) NOT NULL,
    [AllergyDescription]    VARCHAR (500) NULL,
    [AllergyCategory]       VARCHAR (200) NULL,
    [Reaction1]             VARCHAR (200) NULL,
    [ReactionDescription1]  VARCHAR (500) NULL,
    [Severity1]             VARCHAR (100) NULL,
    [Reaction2]             VARCHAR (200) NULL,
    [ReactionDescription2]  VARCHAR (500) NULL,
    [Severity2]             VARCHAR (100) NULL,
    [ETLCreatedDate]        DATETIME2 (6) NOT NULL,
    [ETLModifiedDate]       DATETIME2 (6) NULL,
    [SourceSystemName]      VARCHAR (100) NOT NULL,
    [ETLCreatedBatchID]     BIGINT        NOT NULL,
    [ETLModifiedBatchID]    BIGINT        NULL,
    [ISDeleted]             BIT           NOT NULL,
    [HashValue]             VARCHAR (256) NOT NULL
);


GO
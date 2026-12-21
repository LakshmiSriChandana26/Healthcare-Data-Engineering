CREATE TABLE [edw].[DimAllergy] (
    [AllergyKey]         BIGINT        NOT NULL,
    [AllergyCode]        VARCHAR (100) NOT NULL,
    [CodingSystem]       VARCHAR (100) NULL,
    [AllergyDescription] VARCHAR (500) NULL,
    [AllergyType]        VARCHAR (200) NULL,
    [AllergyCategory]    VARCHAR (200) NULL,
    [ETLCreatedDate]     DATETIME2 (6) NOT NULL,
    [ETLModifiedDate]    DATETIME2 (6) NULL,
    [SourceSystemName]   VARCHAR (100) NOT NULL,
    [ETLCreatedBatchID]  BIGINT        NOT NULL,
    [ETLModifiedBatchID] BIGINT        NULL,
    [ISDeleted]          BIT           NOT NULL,
    [HashValue]          VARCHAR (256) NOT NULL
);


GO
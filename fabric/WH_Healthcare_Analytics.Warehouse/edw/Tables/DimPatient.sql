CREATE TABLE [edw].[DimPatient] (
    [PatientKey]         BIGINT        NOT NULL,
    [PatientID]          VARCHAR (100) NOT NULL,
    [BirthDate]          DATE          NULL,
    [DeathDate]          DATE          NULL,
    [FirstName]          VARCHAR (200) NULL,
    [MiddleName]         VARCHAR (200) NULL,
    [LastName]           VARCHAR (200) NULL,
    [Gender]             VARCHAR (50)  NULL,
    [Race]               VARCHAR (100) NULL,
    [Ethnicity]          VARCHAR (100) NULL,
    [MaritalStatus]      VARCHAR (50)  NULL,
    [Address]            VARCHAR (500) NULL,
    [City]               VARCHAR (200) NULL,
    [State]              VARCHAR (100) NULL,
    [Zip]                VARCHAR (30)  NULL,
    [BirthPlace]         VARCHAR (300) NULL,
    [ETLCreatedDate]     DATETIME2 (6) NOT NULL,
    [ETLModifiedDate]    DATETIME2 (6) NULL,
    [SourceSystemName]   VARCHAR (100) NOT NULL,
    [ETLCreatedBatchID]  BIGINT        NOT NULL,
    [ETLModifiedBatchID] BIGINT        NULL,
    [ISDeleted]          BIT           NOT NULL,
    [HashValue]          VARCHAR (256) NOT NULL
);


GO
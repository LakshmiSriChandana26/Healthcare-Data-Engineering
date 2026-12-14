CREATE TABLE [ctl].[ETLControl] (
    [ETLControlID]           BIGINT         IDENTITY NOT NULL,
    [ConfigKey]              VARCHAR (1000) NOT NULL,
    [ProcessingStage]        VARCHAR (50)   NOT NULL,
    [SourceSystem]           VARCHAR (128)  NULL,
    [SourceType]             VARCHAR (50)   NULL,
    [SourceDetailsJSON]      VARCHAR (MAX)  NULL,
    [SinkDetailsJSON]        VARCHAR (MAX)  NULL,
    [LoadType]               VARCHAR (30)   NULL,
    [WatermarkColumnName]    VARCHAR (256)  NULL,
    [DeltaDetectType]        VARCHAR (100)  NULL,
    [SinkWriteBatchSize]     INT            NULL,
    [DIU]                    INT            NULL,
    [TriggerType]            VARCHAR (30)   NULL,
    [LoadSequence]           INT            NULL,
    [SourceQuery]            VARCHAR (MAX)  NULL,
    [TransformationType]     VARCHAR (100)  NULL,
    [TransformationNotebook] VARCHAR (256)  NULL,
    [IsActive]               BIT            NOT NULL,
    [ETLCreatedDate]         DATETIME2 (6)  NOT NULL,
    [ETLModifiedDate]        DATETIME2 (6)  NULL
);


GO
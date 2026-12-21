CREATE TABLE [ctl].[SourceConfig] (
    [SourceConfigId]        BIGINT        IDENTITY NOT NULL,
    [SourceSystemId]        BIGINT        NOT NULL,
    [SourceSchemaOrFolder]  VARCHAR (300) NOT NULL,
    [SourceObjectName]      VARCHAR (300) NOT NULL,
    [FileSheetOrDelimiter]  VARCHAR (100) NULL,
    [LoadType]              VARCHAR (20)  NOT NULL,
    [WatermarkColumn]       VARCHAR (100) NULL,
    [WatermarkType]         VARCHAR (20)  NULL,
    [LastWatermarkValue]    VARCHAR (100) NULL,
    [TargetLakehouse]       VARCHAR (100) NOT NULL,
    [TargetRawFolder]       VARCHAR (300) NOT NULL,
    [TargetRawTableName]    VARCHAR (150) NOT NULL,
    [BatchGroup]            VARCHAR (50)  NOT NULL,
    [IsActive]              BIT           NOT NULL,
    [CreatedAt]             DATETIME2 (6) NULL,
    [UpdatedAt]             DATETIME2 (6) NULL,
    [PrimaryKeyColumn]      VARCHAR (200) NULL,
    [ChangeTrackingEnabled] BIT           NULL
);


GO
CREATE TABLE [ctl].[Stg_SourceConfig] (
    [SourceSystemName]      VARCHAR (200) NULL,
    [SourceSchemaOrFolder]  VARCHAR (300) NULL,
    [SourceObjectName]      VARCHAR (300) NULL,
    [FileSheetOrDelimiter]  VARCHAR (100) NULL,
    [LoadType]              VARCHAR (50)  NULL,
    [WatermarkColumn]       VARCHAR (200) NULL,
    [WatermarkType]         VARCHAR (50)  NULL,
    [InitialWatermarkValue] VARCHAR (100) NULL,
    [TargetLakehouse]       VARCHAR (200) NULL,
    [TargetRawFolder]       VARCHAR (300) NULL,
    [TargetRawTableName]    VARCHAR (200) NULL,
    [BatchGroup]            VARCHAR (100) NULL,
    [IsActive]              BIT           NULL,
    [PrimaryKeyColumn]      VARCHAR (200) NULL
);


GO
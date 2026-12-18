CREATE TABLE [ctl].[Stg_EDWConfig] (
    [EntityType]         VARCHAR (100) NULL,
    [ExecutionOrder]     INT           NULL,
    [SourceLakehouse]    VARCHAR (200) NULL,
    [TargetWarehouse]    VARCHAR (200) NULL,
    [TargetSchema]       VARCHAR (100) NULL,
    [TargetEDWTableName] VARCHAR (200) NULL,
    [BatchGroup]         VARCHAR (100) NULL,
    [IsActive]           BIT           NULL
);


GO
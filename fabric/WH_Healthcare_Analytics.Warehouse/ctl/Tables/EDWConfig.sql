CREATE TABLE [ctl].[EDWConfig] (
    [EDWConfigId]        BIGINT        IDENTITY NOT NULL,
    [EntityType]         VARCHAR (20)  NOT NULL,
    [ExecutionOrder]     INT           NOT NULL,
    [SourceLakehouse]    VARCHAR (100) NULL,
    [TargetWarehouse]    VARCHAR (100) NOT NULL,
    [TargetSchema]       VARCHAR (50)  NOT NULL,
    [TargetEDWTableName] VARCHAR (150) NOT NULL,
    [BatchGroup]         VARCHAR (50)  NOT NULL,
    [IsActive]           BIT           NOT NULL,
    [CreatedAt]          DATETIME2 (6) NULL,
    [UpdatedAt]          DATETIME2 (6) NULL
);


GO
CREATE TABLE [ctl].[SourceSystemConfig] (
    [SourceSystemId]   BIGINT        IDENTITY NOT NULL,
    [SourceSystemName] VARCHAR (100) NOT NULL,
    [SourceType]       VARCHAR (30)  NOT NULL,
    [ConnectionId]     VARCHAR (200) NULL,
    [CreatedAt]        DATETIME2 (6) NULL,
    [UpdatedAt]        DATETIME2 (6) NULL,
    [ConnectionName]   VARCHAR (200) NULL
);


GO
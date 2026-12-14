CREATE TABLE [ctl].[SourceTableConfig] (
    [TableConfigID]    INT            NOT NULL,
    [SourceSystemID]   INT            NOT NULL,
    [SourceSchema]     VARCHAR (128)  NULL,
    [SourceTableName]  VARCHAR (256)  NOT NULL,
    [SourceObjectPath] VARCHAR (1000) NULL,
    [TargetSchema]     VARCHAR (128)  NOT NULL,
    [TargetTableName]  VARCHAR (256)  NOT NULL,
    [LoadType]         VARCHAR (30)   NOT NULL,
    [WatermarkColumn]  VARCHAR (256)  NULL,
    [LoadSequence]     INT            NOT NULL,
    [IsActive]         BIT            NOT NULL,
    [CreatedDate]      DATETIME2 (6)  NOT NULL,
    [ModifiedDate]     DATETIME2 (6)  NULL
);


GO

ALTER TABLE [ctl].[SourceTableConfig]
    ADD CONSTRAINT [PK_SourceTableConfig] PRIMARY KEY NONCLUSTERED ([TableConfigID] ASC) NOT ENFORCED;


GO
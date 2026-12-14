CREATE TABLE [ctl].[SourceColumnConfig] (
    [ColumnConfigID]   INT           NOT NULL,
    [TableConfigID]    INT           NOT NULL,
    [SourceColumnName] VARCHAR (256) NOT NULL,
    [SourceDataType]   VARCHAR (128) NOT NULL,
    [TargetColumnName] VARCHAR (256) NOT NULL,
    [TargetDataType]   VARCHAR (128) NOT NULL,
    [IsNullable]       BIT           NOT NULL,
    [ColumnOrder]      INT           NOT NULL,
    [IsActive]         BIT           NOT NULL
);


GO

ALTER TABLE [ctl].[SourceColumnConfig]
    ADD CONSTRAINT [PK_SourceColumnConfig] PRIMARY KEY NONCLUSTERED ([ColumnConfigID] ASC) NOT ENFORCED;


GO
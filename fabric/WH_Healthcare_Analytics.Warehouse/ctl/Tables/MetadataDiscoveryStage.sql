CREATE TABLE [ctl].[MetadataDiscoveryStage] (
    [SourceSystemID]     INT           NOT NULL,
    [SourceSchema]       VARCHAR (128) NOT NULL,
    [SourceTableName]    VARCHAR (256) NOT NULL,
    [SourceColumnName]   VARCHAR (256) NOT NULL,
    [SourceDataType]     VARCHAR (128) NOT NULL,
    [CharacterMaxLength] INT           NULL,
    [NumericPrecision]   INT           NULL,
    [NumericScale]       INT           NULL,
    [IsNullable]         VARCHAR (3)   NOT NULL,
    [ColumnOrder]        INT           NOT NULL,
    [DiscoveryDate]      DATETIME2 (6) NOT NULL
);


GO
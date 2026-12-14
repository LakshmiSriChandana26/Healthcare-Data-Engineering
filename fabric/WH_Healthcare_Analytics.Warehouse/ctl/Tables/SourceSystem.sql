CREATE TABLE [ctl].[SourceSystem] (
    [SourceSystemID]   INT           NOT NULL,
    [SourceSystemName] VARCHAR (100) NOT NULL,
    [SourceType]       VARCHAR (50)  NOT NULL,
    [Description]      VARCHAR (500) NULL,
    [IsActive]         BIT           NOT NULL,
    [CreatedDate]      DATETIME2 (6) NOT NULL,
    [ModifiedDate]     DATETIME2 (6) NULL
);


GO

ALTER TABLE [ctl].[SourceSystem]
    ADD CONSTRAINT [PK_SourceSystem] PRIMARY KEY NONCLUSTERED ([SourceSystemID] ASC) NOT ENFORCED;


GO
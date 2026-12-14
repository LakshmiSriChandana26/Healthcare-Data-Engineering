CREATE TABLE [ctl].[LoadDependency] (
    [DependencyID]           INT          NOT NULL,
    [TableConfigID]          INT          NOT NULL,
    [DependsOnTableConfigID] INT          NOT NULL,
    [DependencyType]         VARCHAR (50) NOT NULL,
    [IsActive]               BIT          NOT NULL
);


GO

ALTER TABLE [ctl].[LoadDependency]
    ADD CONSTRAINT [PK_LoadDependency] PRIMARY KEY NONCLUSTERED ([DependencyID] ASC) NOT ENFORCED;


GO
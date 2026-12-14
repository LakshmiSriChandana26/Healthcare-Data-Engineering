CREATE TABLE [ctl].[ExecutionLog] (
    [LogId]          BIGINT        IDENTITY NOT NULL,
    [PipelineRunId]  VARCHAR (100) NOT NULL,
    [Stage]          VARCHAR (30)  NOT NULL,
    [SourceConfigId] BIGINT        NULL,
    [EDWConfigId]    BIGINT        NULL,
    [SourceObject]   VARCHAR (300) NULL,
    [TargetObject]   VARCHAR (300) NULL,
    [Status]         VARCHAR (20)  NOT NULL,
    [WatermarkFrom]  VARCHAR (100) NULL,
    [WatermarkTo]    VARCHAR (100) NULL,
    [ErrorMessage]   VARCHAR (MAX) NULL,
    [StartTime]      DATETIME2 (6) NULL,
    [EndTime]        DATETIME2 (6) NULL
);


GO
CREATE TABLE [ctl].[ETLAuditLog] (
    [AuditLogID]        BIGINT        NOT NULL,
    [BatchID]           VARCHAR (100) NOT NULL,
    [ETLControlID]      BIGINT        NOT NULL,
    [ProcessingStage]   VARCHAR (50)  NOT NULL,
    [SourceDetailsJSON] VARCHAR (MAX) NULL,
    [SinkDetailsJSON]   VARCHAR (MAX) NULL,
    [PipelineName]      VARCHAR (256) NULL,
    [NotebookName]      VARCHAR (256) NULL,
    [LoadType]          VARCHAR (30)  NULL,
    [TriggerType]       VARCHAR (30)  NULL,
    [ExecutionStatus]   VARCHAR (30)  NOT NULL,
    [ETLStartDate]      DATETIME2 (6) NULL,
    [ETLEndDate]        DATETIME2 (6) NULL,
    [RowsRead]          BIGINT        NULL,
    [RowsInserted]      BIGINT        NULL,
    [RowsUpdated]       BIGINT        NULL,
    [RowsDeactivated]   BIGINT        NULL,
    [RowsDeleted]       BIGINT        NULL,
    [RowsRejected]      BIGINT        NULL,
    [ErrorMessage]      VARCHAR (MAX) NULL,
    [ETLCreatedDate]    DATETIME2 (6) NOT NULL
);


GO
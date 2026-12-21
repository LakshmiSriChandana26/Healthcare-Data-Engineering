CREATE TABLE [ctl].[WatermarkConfig] (
    [WatermarkID]               BIGINT        IDENTITY NOT NULL,
    [SourceConfigId]            BIGINT        NOT NULL,
    [TrackingType]              VARCHAR (30)  NOT NULL,
    [WatermarkColumn]           VARCHAR (256) NULL,
    [LastWatermarkValue]        VARCHAR (200) NULL,
    [LastChangeTrackingVersion] BIGINT        NULL,
    [LastSuccessfulLoadDate]    DATETIME2 (6) NULL,
    [IsActive]                  BIT           NOT NULL,
    [CreatedDate]               DATETIME2 (6) NOT NULL,
    [ModifiedDate]              DATETIME2 (6) NULL
);


GO
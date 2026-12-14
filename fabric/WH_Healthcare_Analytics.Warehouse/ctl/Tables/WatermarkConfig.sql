CREATE TABLE [ctl].[WatermarkConfig] (
    [WatermarkID]            INT           NOT NULL,
    [TableConfigID]          INT           NOT NULL,
    [WatermarkColumn]        VARCHAR (256) NOT NULL,
    [LastWatermarkValue]     VARCHAR (200) NULL,
    [LastSuccessfulLoadDate] DATETIME2 (6) NULL,
    [IsActive]               BIT           NOT NULL,
    [ModifiedDate]           DATETIME2 (6) NULL
);


GO

ALTER TABLE [ctl].[WatermarkConfig]
    ADD CONSTRAINT [PK_WatermarkConfig] PRIMARY KEY NONCLUSTERED ([WatermarkID] ASC) NOT ENFORCED;


GO
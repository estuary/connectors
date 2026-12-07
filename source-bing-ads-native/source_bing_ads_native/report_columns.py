"""Which report columns are attributes and which are performance statistics.

Microsoft returns one row for each combination of the attribute values in a
report, so the attribute columns decide a custom report's key. The connector
does not know which columns each report type has: Microsoft checks that when
a report is submitted.

The lists hold every column of the report types in `ReportType`, read from
Microsoft's column value sets. Microsoft's guide classifies about two thirds
of them. The others are classified here by their descriptions.
https://learn.microsoft.com/en-us/advertising/guides/report-attributes-performance-statistics?view=bingads-13
https://learn.microsoft.com/en-us/advertising/reporting-service/reporting-value-sets?view=bingads-13
"""

# Moving a column between these sets changes the key of every custom report
# that requests it, and a changed key needs the collection reset.

# Numbers that Microsoft computes for a row. They are never in a key. The
# guide lists five of them (`RevenuePerAppInstall`, `RevenuePerDownload`,
# `TotalClicksOnAdElements`, `ViewThroughConversionRate` and
# `ViewThroughCostPerConversion`) as attributes, but they are computed numbers.
STATISTIC_COLUMNS = frozenset(
    {
        "AbsoluteTopImpressionRatePercent", "AbsoluteTopImpressionShareLostToBudgetPercent",
        "AbsoluteTopImpressionShareLostToRankPercent", "AbsoluteTopImpressionSharePercent",
        "AllConversionRate", "AllConversions", "AllConversionsQualified",
        "AllCostPerConversion", "AllReturnOnAdSpend", "AllRevenue",
        "AllRevenuePerConversion", "AppInstalls", "AssistedClicks", "AssistedConversions",
        "AssistedConversionsQualified", "AssistedImpressions", "Assists",
        "AudienceImpressionLostToBudgetPercent", "AudienceImpressionLostToRankPercent",
        "AudienceImpressionSharePercent", "AverageCPV", "AverageCpc", "AverageCpm",
        "AveragePosition", "AverageWatchTimePerImpression", "AverageWatchTimePerVideoView",
        "AvgBookedABW", "AvgBookedNights", "AvgTargetCPA", "AvgTargetImpressionShare",
        "AvgTargetRoas", "BenchmarkBid", "BenchmarkCtr", "CPI", "CPP", "CPS", "ClickShare",
        "ClickSharePercent", "Clicks", "CompletedVideoViews", "ConversionRate",
        "Conversions", "ConversionsQualified", "CostPerAssist", "CostPerConversion",
        "CostPerConversionQualified", "CostPerDownload", "CostPerInstall", "CostPerSale",
        "Ctr", "Downloads", "EligibleImpressions", "ExactMatchImpressionSharePercent",
        "ExtendedCost", "GrossReturnOnAdSpend", "ImpressionLostToBudgetPercent",
        "ImpressionLostToRankAggPercent", "ImpressionLostToRankPercent", "ImpressionShare",
        "ImpressionSharePercent", "Impressions", "Installs", "LowQualityClicks",
        "LowQualityClicksPercent", "LowQualityConversionRate", "LowQualityConversions",
        "LowQualityConversionsQualified", "LowQualityGeneralClicks",
        "LowQualityImpressions", "LowQualityImpressionsPercent",
        "LowQualitySophisticatedClicks", "MissedImpressions",
        "MissedImpressionsInsufficientBid", "MissedImpressionsNoBid",
        "MissedImpressionsNoTax", "MissedImpressionsOther",
        "MissedImpressionsSpendingCapReached", "NetReturnOnAdSpend", "NetRevenue",
        "NewCustomerCPA", "NewCustomerConversionRate", "NewCustomerConversions",
        "NewCustomerCount", "NewCustomerReturnOnAdSpend", "NewCustomerRevenue",
        "NewCustomerSpend", "PartnerImpressions", "PhoneCalls", "PhoneImpressions",
        "PostClickDownloadRate", "PostClickInstallRate", "PostInstallPurchaseRate",
        "PostInstallSubscriptionRate", "Ptr", "Purchases", "QuantityBought", "ROAS",
        "RelativeCtr", "ReturnOnAdSpend", "Revenue", "RevenuePerAppInstall",
        "RevenuePerAssist", "RevenuePerConversion", "RevenuePerDownload",
        "RevenuePerInstall", "RevenuePerSale", "Sales", "SearchVolume", "Spend",
        "Subscriptions", "TopImpressionRatePercent",
        "TopImpressionShareLostToBudgetPercent", "TopImpressionShareLostToRankPercent",
        "TopImpressionSharePercent", "TotalClicks", "TotalClicksOnAdElements",
        "TotalWatchTimeInMS", "UnknownCustomerConversions", "UnknownCustomerRevenue",
        "VideoCompletionRate", "VideoViews", "VideoViewsAt25Percent",
        "VideoViewsAt50Percent", "VideoViewsAt75Percent", "ViewThroughConversionRate",
        "ViewThroughConversions", "ViewThroughConversionsQualified",
        "ViewThroughCostPerConversion", "ViewThroughRate", "ViewThroughRevenue",
    }
)

# Values that describe what a row is about. A column that is in neither list
# is refused, because the connector cannot tell if it belongs in the key.
ATTRIBUTE_COLUMNS = frozenset(
    {
        "AccountId", "AccountName", "AccountNumber", "AccountStatus", "AdDescription",
        "AdDescription2", "AdDistribution", "AdExtensionId", "AdExtensionPropertyValue",
        "AdExtensionType", "AdExtensionTypeId", "AdExtensionVersion", "AdGroupCriterionId",
        "AdGroupId", "AdGroupLabels", "AdGroupName", "AdGroupStatus", "AdGroupType", "AdId",
        "AdLabels", "AdRelevance", "AdStatus", "AdStrength", "AdStrengthActionItems",
        "AdTitle", "AdType", "AdvancedBookingWindow", "AdvertiserHotelId", "AgeGroup",
        "AppBundle", "AppName", "AppStoreUrl", "AssetContent", "AssetGroupId",
        "AssetGroupName", "AssetGroupStatus", "AssetId", "AssetSource", "AssetType",
        "AssociationId", "AssociationLevel", "AssociationStatus", "AudienceId",
        "AudienceName", "AudienceType", "BaseCampaignId", "BidAdjustment", "BidMatchType",
        "BidStrategyType", "BookedABW", "BookedLengthOfStay", "Brand",
        "BudgetAssociationStatus", "BudgetName", "BudgetStatus", "BusinessName",
        "CampaignHotelId", "CampaignId", "CampaignLabels", "CampaignName", "CampaignStatus",
        "CampaignType", "Category", "Category0", "Category1", "Category2", "CategoryList",
        "Channel", "CheckInDate", "CheckInDateDayOfWeek", "City", "ClickType",
        "ClickTypeId", "CollectionId", "CombinationLongHeadline", "CompanyName",
        "Condition", "ConversionDelay", "Country", "CountryName", "CountryOfSale", "County",
        "Currency", "CurrencyCode", "CurrentMaxCpc", "CustomLabel0", "CustomLabel1",
        "CustomLabel2", "CustomLabel3", "CustomLabel4", "CustomLinkedInName",
        "CustomParameters", "CustomerId", "CustomerName", "DateType", "DeliveredMatchType",
        "Description", "Description1", "Description2", "DestinationUrl", "DeviceOS",
        "DeviceType", "DisplayUrl", "DynamicAdTarget", "DynamicAdTargetId",
        "DynamicAdTargetStatus", "ExpectedCtr", "FeedId", "FeedItemId", "FeedLabel",
        "FeedUrl", "FinalAppUrl", "FinalMobileUrl", "FinalUrl", "FinalUrlSource",
        "FinalUrlSuffix", "FirstPageBid", "GTIN", "Gender", "Goal", "GoalId", "GoalType",
        "Headline", "Headline1", "Headline2", "Headline3", "HeadlineSource",
        "HistoricalAdRelevance", "HistoricalExpectedCtr", "HistoricalLandingPageExperience",
        "HistoricalQualityScore", "HotelGroup", "HotelGroupNodeId", "HotelName", "Image",
        "IndustryName", "JobFunctionName", "JobSeniorityName", "Keyword", "KeywordId",
        "KeywordLabels", "KeywordStatus", "LandingPageExperience", "LandingPageTitle",
        "Language", "LengthOfStay", "LinkedInSegmentId", "LinkedInSegmentName",
        "LinkedInSegmentType", "LocalStoreCode", "LocationId", "LocationType", "Logo",
        "LongHeadline", "MPN", "Mainline1Bid", "MainlineBid", "MarketingObjective",
        "MerchantProductId", "MetroArea", "MostSpecificLocation", "Neighborhood", "Network",
        "NumOfCampaigns", "OfferLanguage", "Owner", "Param1", "Param2", "Param3",
        "PartitionType", "Path1", "Path2", "PortfolioBidStrategyName",
        "PortfolioBidStrategyStatus", "PostalCode", "Price", "ProductBought",
        "ProductBoughtTitle", "ProductCategory1", "ProductCategory2", "ProductCategory3",
        "ProductCategory4", "ProductCategory5", "ProductGroup", "ProductType1",
        "ProductType2", "ProductType3", "ProductType4", "ProductType5",
        "ProximityTargetLocation", "PublisherUrl", "QualityImpact", "QualityScore",
        "QueryIntentCity", "QueryIntentCountry", "QueryIntentCounty", "QueryIntentDMA",
        "QueryIntentLocationId", "QueryIntentNeighborhood", "QueryIntentPostalCode",
        "QueryIntentState", "Radius", "SearchCategory", "SearchQuery", "SellerName",
        "SiteType", "SourceHotelId", "StarRating", "State", "Status", "StoreId",
        "SubChannel", "TargetAdPositionType", "TargetCPA", "TargetImpressionShare",
        "TargetRoas", "TargetingSetting", "TimeZone", "Title", "TitlePart1", "TitlePart2",
        "TitlePart3", "TopVsOther", "TrackingTemplate", "UserCountry", "WebsiteCoverage",
    }
)

# Attributes that describe one entity, and the ID column of that entity. Such
# a column is left out of the key when the ID is also requested: the ID
# already separates the rows, and a name or status can change later, which
# would leave the old row behind under another key. Without the ID, the
# column stays in the key so rows of two entities are not merged.
DESCRIBED_BY = {
    "AccountName": "AccountId",
    "AccountNumber": "AccountId",
    "AccountStatus": "AccountId",
    "CurrencyCode": "AccountId",
    "CustomerId": "AccountId",
    "CustomerName": "AccountId",
    "CampaignName": "CampaignId",
    "CampaignStatus": "CampaignId",
    "CampaignType": "CampaignId",
    "CampaignLabels": "CampaignId",
    "BaseCampaignId": "CampaignId",
    "BudgetName": "CampaignId",
    "BudgetStatus": "CampaignId",
    "BudgetAssociationStatus": "CampaignId",
    "AdGroupName": "AdGroupId",
    "AdGroupStatus": "AdGroupId",
    "AdGroupType": "AdGroupId",
    "AdGroupLabels": "AdGroupId",
    "AdTitle": "AdId",
    "AdDescription": "AdId",
    "AdDescription2": "AdId",
    "AdType": "AdId",
    "AdStatus": "AdId",
    "AdLabels": "AdId",
    "AdStrength": "AdId",
    "AdStrengthActionItems": "AdId",
    "BusinessName": "AdId",
    "DisplayUrl": "AdId",
    "Path1": "AdId",
    "Path2": "AdId",
    "TitlePart1": "AdId",
    "TitlePart2": "AdId",
    "TitlePart3": "AdId",
    "Keyword": "KeywordId",
    "KeywordStatus": "KeywordId",
    "KeywordLabels": "KeywordId",
    "AssetGroupName": "AssetGroupId",
    "AssetGroupStatus": "AssetGroupId",
    "AudienceName": "AudienceId",
    "AudienceType": "AudienceId",
    "Goal": "GoalId",
    "GoalType": "GoalId",
    "AssetContent": "AssetId",
    "AssetSource": "AssetId",
    "AssetType": "AssetId",
    "DynamicAdTarget": "DynamicAdTargetId",
    "DynamicAdTargetStatus": "DynamicAdTargetId",
}

# The report types that have each ID column that `DESCRIBED_BY` names, read
# from Microsoft's column value sets. A name can only need its ID column in
# a report type that has the ID. `AccountId` is left out, because every row
# is of one account.
REPORT_TYPES_WITH_ID = {
    "AdGroupId": frozenset(
        {
            "AdDynamicTextPerformance",
            "AdExtensionByAd",
            "AdExtensionByKeyword",
            "AdExtensionDetail",
            "AdGroupPerformance",
            "AdPerformance",
            "AgeGenderAudience",
            "AssetPerformance",
            "AudiencePerformance",
            "CombinationPerformance",
            "ConversionPerformance",
            "DSAAutoTargetPerformance",
            "DSACategoryPerformance",
            "DSASearchQueryPerformance",
            "DestinationUrlPerformance",
            "FeedItemPerformance",
            "GeographicPerformance",
            "GoalsAndFunnels",
            "HotelDimensionPerformance",
            "HotelGroupPerformance",
            "KeywordPerformance",
            "MMMPerformance",
            "ProductDimensionPerformance",
            "ProductPartitionPerformance",
            "ProductPartitionUnitPerformance",
            "ProductSearchQueryPerformance",
            "ProfessionalDemographicsAudience",
            "PublisherUsagePerformance",
            "SearchInsightPerformance",
            "SearchQueryPerformance",
            "SearchTermLandingPage",
            "ShareOfVoice",
            "UserLocationPerformance",
        }
    ),
    "AdId": frozenset(
        {
            "AdDynamicTextPerformance",
            "AdExtensionByAd",
            "AdExtensionDetail",
            "AdPerformance",
            "AssetPerformance",
            "CombinationPerformance",
            "DSAAutoTargetPerformance",
            "DSACategoryPerformance",
            "DSASearchQueryPerformance",
            "DestinationUrlPerformance",
            "FeedItemPerformance",
            "HotelDimensionPerformance",
            "HotelGroupPerformance",
            "KeywordPerformance",
            "ProductDimensionPerformance",
            "ProductPartitionPerformance",
            "ProductPartitionUnitPerformance",
            "ProductSearchQueryPerformance",
            "SearchQueryPerformance",
            "SearchTermLandingPage",
        }
    ),
    "AssetGroupId": frozenset(
        {
            "AgeGenderAudience",
            "AppsPerformance",
            "AssetGroupPerformance",
            "AssetPerformance",
            "AudiencePerformance",
            "CombinationPerformance",
            "GeographicPerformance",
            "GoalsAndFunnels",
            "MMMPerformance",
            "ProductDimensionPerformance",
            "ProductPartitionPerformance",
            "ProductPartitionUnitPerformance",
            "ProductSearchQueryPerformance",
            "ProfessionalDemographicsAudience",
            "PublisherUsagePerformance",
            "SearchInsightPerformance",
            "SearchQueryPerformance",
            "UserLocationPerformance",
        }
    ),
    "AssetId": frozenset(
        {
            "AssetPerformance",
        }
    ),
    "AudienceId": frozenset(
        {
            "AudiencePerformance",
        }
    ),
    "CampaignId": frozenset(
        {
            "AdExtensionByAd",
            "AdExtensionByKeyword",
            "AdExtensionDetail",
            "AdGroupPerformance",
            "AdPerformance",
            "AgeGenderAudience",
            "AppsPerformance",
            "AssetGroupPerformance",
            "AssetPerformance",
            "AudiencePerformance",
            "BidStrategy",
            "CampaignPerformance",
            "CombinationPerformance",
            "ConversionPerformance",
            "DSAAutoTargetPerformance",
            "DSACategoryPerformance",
            "DSASearchQueryPerformance",
            "DestinationUrlPerformance",
            "FeedItemPerformance",
            "GeographicPerformance",
            "GoalsAndFunnels",
            "HotelDimensionPerformance",
            "HotelGroupPerformance",
            "KeywordPerformance",
            "MMMPerformance",
            "ProductDimensionPerformance",
            "ProductPartitionPerformance",
            "ProductPartitionUnitPerformance",
            "ProductSearchQueryPerformance",
            "ProfessionalDemographicsAudience",
            "PublisherUsagePerformance",
            "SearchInsightPerformance",
            "SearchQueryPerformance",
            "SearchTermLandingPage",
            "ShareOfVoice",
            "UserLocationPerformance",
        }
    ),
    "DynamicAdTargetId": frozenset(
        {
            "DSAAutoTargetPerformance",
            "DSASearchQueryPerformance",
        }
    ),
    "GoalId": frozenset(
        {
            "AdExtensionByAd",
            "AdGroupPerformance",
            "AdPerformance",
            "ConversionPerformance",
            "DSAAutoTargetPerformance",
            "GoalsAndFunnels",
            "KeywordPerformance",
            "ProductDimensionPerformance",
        }
    ),
    "KeywordId": frozenset(
        {
            "AdExtensionByKeyword",
            "ConversionPerformance",
            "GoalsAndFunnels",
            "KeywordPerformance",
            "SearchQueryPerformance",
            "ShareOfVoice",
        }
    ),
}

# Settings that change while the row stays the same row. One is left out of
# the key when the column that identifies its owner is also requested.
# Without that column, the setting is all that holds two rows apart.
SETTING_OWNER = {
    "AssociationStatus": "AssociationId",
    "BidAdjustment": "AssociationId",
    "TargetingSetting": "AssociationId",
    # The ad group report's `Status` is the ad group's.
    "Status": "AdGroupId",
    # The bid strategy report has no ID column for a portfolio bid strategy.
    "PortfolioBidStrategyStatus": "PortfolioBidStrategyName",
    "TargetCPA": "PortfolioBidStrategyName",
    "TargetImpressionShare": "PortfolioBidStrategyName",
    "TargetRoas": "PortfolioBidStrategyName",
}

# Attributes that describe a different entity in each report type. In the
# keyword report `QualityScore` is the keyword's, and in the campaign report
# it is the campaign's. `custom_reports.ENTITY_ID` names the ID column for
# the report types where the entity is known.
ENTITY_ATTRIBUTES = frozenset(
    {
        "AdRelevance", "BidStrategyType", "CurrentMaxCpc", "CustomParameters",
        "DestinationUrl", "ExpectedCtr", "FinalAppUrl", "FinalMobileUrl", "FinalUrl",
        "FinalUrlSuffix", "FirstPageBid", "HistoricalAdRelevance",
        "HistoricalExpectedCtr", "HistoricalLandingPageExperience",
        "HistoricalQualityScore", "LandingPageExperience", "Mainline1Bid",
        "MainlineBid", "Param1", "Param2", "Param3", "QualityImpact", "QualityScore",
        "TrackingTemplate",
    }
)

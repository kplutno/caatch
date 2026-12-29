export interface SourceLink {
  id: string;
  target_type: string;
  target_id: string;
  source_name: string;
  external_id: string;
  url: string;
  title?: string | null;
  revision_id?: string | null;
  published_at?: string | null;
  source_updated_at?: string | null;
  fetched_at: string;
}

export interface ArticleCopy {
  publication_id: string;
  title: string;
  publisher?: string | null;
  url?: string | null;
  published_at?: string | null;
}

export interface WeightedConnection {
  id: string;
  label: string;
  description?: string | null;
  counterpart_id: string;
  counterpart_name: string;
  counterpart_type: 'person' | 'event' | 'place' | 'organization' | string;
  counterpart_description?: string | null;
  counterpart_url?: string | null;
  counterpart_publisher?: string | null;
  counterpart_country_code?: string | null;
  counterpart_country_name?: string | null;
  counterpart_city?: string | null;
  counterpart_occurred_at?: string | null;
  counterpart_ended_at?: string | null;
  counterpart_published_at?: string | null;
  counterpart_source_updated_at?: string | null;
  counterpart_is_parent_event?: boolean;
  counterpart_parent_event_id?: string | null;
  counterpart_event_size?: 'minor' | 'medium' | 'major' | string | null;
  counterpart_event_scope?: 'local' | 'national' | 'international' | 'global' | string | null;
  counterpart_subevent_count?: number;
  start_time?: string | null;
  end_time?: string | null;
  effective_at?: string | null;
  freshness: number;
  weight: number;
  is_ongoing: boolean;
  sources?: SourceLink[];
  also_published_on?: ArticleCopy[];
  article_copies_count?: number;
}

export interface FeedPerson {
  id: string;
  name: string;
  type: string;
  description?: string | null;
  country_code?: string | null;
  country_name?: string | null;
  region?: string | null;
  city?: string | null;
  latitude?: number | null;
  longitude?: number | null;
  place_kind?: string | null;
  occurred_at?: string | null;
  ended_at?: string | null;
  published_at?: string | null;
  source_updated_at?: string | null;
  external_id?: string | null;
  is_fictional?: boolean;
  is_journalist?: boolean;
  media_leaning?: string | null;
  media_reliability?: number | null;
  origin?: string;
  connection_count: number;
  relevance_score: number;
  connection_breakdown?: Record<string, number>;
  top_connections?: WeightedConnection[];
  sources?: SourceLink[];
}

export interface PaginatedPeopleResponse {
  items: FeedPerson[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
  next_cursor?: string | null;
}

export interface PaginatedConnectionsResponse {
  items: WeightedConnection[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
  next_cursor?: string | null;
}

export interface EventDetail {
  id: string;
  name: string;
  type: string;
  description?: string | null;
  url?: string | null;
  publisher?: string | null;
  country_code?: string | null;
  country_name?: string | null;
  region?: string | null;
  city?: string | null;
  latitude?: number | null;
  longitude?: number | null;
  place_kind?: string | null;
  occurred_at?: string | null;
  ended_at?: string | null;
  published_at?: string | null;
  source_updated_at?: string | null;
  external_id?: string | null;
  is_fictional?: boolean;
  is_journalist?: boolean;
  is_parent_event?: boolean;
  parent_event_id?: string | null;
  parent_event_name?: string | null;
  event_size?: 'minor' | 'medium' | 'major' | string | null;
  event_scope?: 'local' | 'national' | 'international' | 'global' | string | null;
  subevent_count?: number;
  media_leaning?: string | null;
  media_reliability?: number | null;
  origin?: string;
  connection_count?: number;
  relevance_score?: number;
  sources?: SourceLink[];
}

export interface PaginatedEventsResponse {
  items: EventDetail[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

export type EntityDetail = EventDetail;

export type TimelineGranularity = 'daily' | 'weekly' | 'monthly';

export interface TimelineEventItem {
  id: string;
  name: string;
  description?: string | null;
  occurred_at?: string | null;
  ended_at?: string | null;
  country_code?: string | null;
  country_name?: string | null;
  is_parent_event: boolean;
  event_size?: string | null;
  event_scope?: string | null;
  subevent_count: number;
  connection_count: number;
  relevance_score: number;
  weight: number;
  importance_score: number;
}

export interface TimelineBucket {
  bucket_key: string;
  bucket_start: string;
  bucket_label: string;
  total_events_in_bucket: number;
  events: TimelineEventItem[];
}

export interface PersonTimelineResponse {
  person_id: string;
  granularity: TimelineGranularity;
  buckets: TimelineBucket[];
  next_before?: string | null;
  has_more: boolean;
  total_buckets: number;
}

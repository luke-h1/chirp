package events

import "github.com/luke-h1/chirp/pkg/snowflake"

const (
	StreamTweets = "tweet.events"
	StreamGraph  = "graph.events"

	TweetCreated = "tweet.created"
	TweetDeleted = "tweet.deleted"

	UserFollowed   = "user.followed"
	UserUnfollowed = "user.unfollowed"
)

type TweetEvent struct {
	TweetID   snowflake.ID  `json:"tweet_id"`
	AuthorID  snowflake.ID  `json:"author_id"`
	ReplyTo   *snowflake.ID `json:"reply_to,omitempty"`
	RetweetOf *snowflake.ID `json:"retweet_of,omitempty"`
}

type FollowEvent struct {
	FollowerID snowflake.ID `json:"follower_id"`
	FolloweeID snowflake.ID `json:"followee_id"`
}

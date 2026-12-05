package interpreter

type tokenKind string

const (
	tokenEOF        tokenKind = "EOF"
	tokenBegin      tokenKind = "BEGIN"
	tokenCommit     tokenKind = "COMMIT"
	tokenRollback   tokenKind = "ROLLBACK"
	tokenSemicolon  tokenKind = ";"
	tokenLeftParen  tokenKind = "("
	tokenRightParen tokenKind = ")"
	tokenComma      tokenKind = ","
	tokenCreate     tokenKind = "CREATE"
	tokenTable      tokenKind = "TABLE"
	tokenInt        tokenKind = "INT"
	tokenText       tokenKind = "TEXT"
	tokenIdentifier tokenKind = "IDENTIFIER"

	tokenFloat tokenKind = "FLOAT"
	tokenBool  tokenKind = "BOOL"

	tokenPrimary tokenKind = "PRIMARY"
	tokenKey     tokenKind = "KEY"
	tokenNot     tokenKind = "NOT"
	tokenNull    tokenKind = "NULL"
	tokenUnique  tokenKind = "UNIQUE"
	tokenDefault tokenKind = "DEFAULT"

	tokenIf     tokenKind = "IF"
	tokenExists tokenKind = "EXISTS"

	tokenTrue  tokenKind = "TRUE"
	tokenFalse tokenKind = "FALSE"

	tokenNumber tokenKind = "NUMBER"
	tokenString tokenKind = "STRING"
	tokenPlus   tokenKind = "+"
	tokenMinus  tokenKind = "-"

	tokenDrop      tokenKind = "DROP"
	tokenAlter     tokenKind = "ALTER"
	tokenAdd       tokenKind = "ADD"
	tokenColumn    tokenKind = "COLUMN"
	tokenRename    tokenKind = "RENAME"
	tokenTo        tokenKind = "TO"
	tokenInsert    tokenKind = "INSERT"
	tokenInto      tokenKind = "INTO"
	tokenValues    tokenKind = "VALUES"
	tokenSelect    tokenKind = "SELECT"
	tokenFrom      tokenKind = "FROM"
	tokenWhere     tokenKind = "WHERE"
	tokenUpdate    tokenKind = "UPDATE"
	tokenSet       tokenKind = "SET"
	tokenDelete    tokenKind = "DELETE"
	tokenAs        tokenKind = "AS"
	tokenAnd       tokenKind = "AND"
	tokenOr        tokenKind = "OR"
	tokenIs        tokenKind = "IS"
	tokenOrder     tokenKind = "ORDER"
	tokenBy        tokenKind = "BY"
	tokenAsc       tokenKind = "ASC"
	tokenDesc      tokenKind = "DESC"
	tokenLimit     tokenKind = "LIMIT"
	tokenOffset    tokenKind = "OFFSET"
	tokenJoin      tokenKind = "JOIN"
	tokenInner     tokenKind = "INNER"
	tokenLeft      tokenKind = "LEFT"
	tokenOuter     tokenKind = "OUTER"
	tokenOn        tokenKind = "ON"
	tokenGroup     tokenKind = "GROUP"
	tokenHaving    tokenKind = "HAVING"
	tokenDistinct  tokenKind = "DISTINCT"
	tokenIndex     tokenKind = "INDEX"
	tokenStar      tokenKind = "*"
	tokenSlash     tokenKind = "/"
	tokenDot       tokenKind = "."
	tokenEq        tokenKind = "="
	tokenNeq       tokenKind = "!="
	tokenLt        tokenKind = "<"
	tokenLte       tokenKind = "<="
	tokenGt        tokenKind = ">"
	tokenGte       tokenKind = ">="
	tokenIsNotNull tokenKind = "IS NOT NULL"
)

type token struct {
	kind tokenKind
	text string
	pos  int
}

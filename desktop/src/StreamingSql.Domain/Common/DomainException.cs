namespace StreamingSql.Domain.Common;

/// <summary>A rule of the domain was broken. The message is written for the person using the app.</summary>
public class DomainException(string message) : Exception(message);
